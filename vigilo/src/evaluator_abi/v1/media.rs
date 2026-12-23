//! Compare real image comparison and video integrity guests. Prepare verified
//! inputs and capture replies before timing. Every reported success has an
//! independent result check through the normal adapter, and every timed call
//! gets a fresh store. Only the isolated benchmark runs the large sweeps.
use anyhow::{
    Result,
    ensure,
};

use super::*;

#[path = "media/fixtures.rs"]
mod fixtures;
const MIB: u64 = 1 << 20;
const MAX: usize = 16 << 20;

struct Bench {
    rt: tokio::runtime::Runtime,
    runtime: Wasm,
    image: PreparedEvaluator,
    video: PreparedEvaluator,
    template: EvaluatorInput,
}

fn binary(output: EvaluatorOutput, expected: bool) -> Result<()> {
    ensure!(
        matches!(output.outcome, EvaluatorOutcome::Completed(Measurement::Binary { value }) if value == expected),
        "unexpected score: {:?}",
        output.outcome
    );
    Ok(())
}

impl Bench {
    fn new(template: EvaluatorInput) -> Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let runtime = Wasm::new(Config::default())?;
        let compile = |name: &str| {
            let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release")
                .join(name);
            PreparedEvaluator::compile(&runtime, &std::fs::read(path)?, &current_identity())
        };
        let image = compile("image_exact.wasm")?;
        let video = compile("response_resource_fixture.wasm")?;
        Ok(Self {
            rt,
            runtime,
            image,
            video,
            template,
        })
    }

    fn capture(&self, input: &mut EvaluatorInput, media: &str, data: &[u8]) -> Result<()> {
        input.actual.streamed_body = None;
        input.actual.streamed_body = self.rt.block_on(async {
            let mut writer =
                tokio::time::timeout(Duration::from_secs(10), Writer::start(media, MAX as u64))
                    .await??;
            for block in data.chunks(BLOCK) {
                writer.append(block).await?;
            }
            let body = writer.finish().await?;
            ensure!(body.digest() == blake3::hash(data).to_hex().as_str());
            Ok::<_, anyhow::Error>(Some(body))
        })?;
        Ok(())
    }

    fn asset(&self, input: &mut EvaluatorInput, media: &str, data: &[u8]) -> Result<()> {
        let requirements = self
            .rt
            .block_on(self.image.asset_requirements(&self.runtime))?;
        input.case_assets = self.rt.block_on(crate::case_reader::image_reference(
            media,
            data,
            requirements,
        ))?;
        Ok(())
    }

    fn reject(&self, input: &EvaluatorInput, code: &str) -> Result<()> {
        // Isolate decoder validation from the work needed to read a large file.
        let validation = self
            .runtime
            .with_store_budgets(128 * MIB, 10_000_000_000, 15000)?;
        let error = self.image.execute(&validation, input.clone()).unwrap_err();
        ensure!(
            error
                .downcast_ref::<EvaluatorReportedError>()
                .is_some_and(|e| e.code == code),
            "expected {code}: {error:?}"
        );
        Ok(())
    }

    fn checks(&self) -> Result<()> {
        for media in ["image/png", "image/webp", "image/bmp"] {
            let mut input = self.template.clone();
            let data = fixtures::image(media, 65, 32, false, false)?;
            self.asset(&mut input, media, &data)?;
            self.capture(&mut input, media, &data)?;
            binary(self.image.execute(&self.runtime, input.clone())?, true)?;
            self.capture(
                &mut input,
                media,
                &fixtures::image(media, 65, 32, false, true)?,
            )?;
            binary(self.image.execute(&self.runtime, input.clone())?, false)?;
            self.capture(&mut input, media, &data[..data.len() / 2])?;
            self.reject(&input, "invalid_response_image")?;
            self.capture(&mut input, media, &data)?;
            self.asset(&mut input, media, &data[..data.len() / 2])?;
            self.reject(&input, "invalid_reference_image")?;
            self.asset(&mut input, media, &data)?;
            for limits in [json!({"max_dimension":64}), json!({"max_pixels":2079})] {
                input.evaluator_config = limits;
                self.reject(&input, "invalid_reference_image")?;
            }
            input.evaluator_config = json!({"max_dimension":65,"max_pixels":2080});
            binary(self.image.execute(&self.runtime, input.clone())?, true)?;
            for limits in [
                json!({"max_dimension":8193}),
                json!({"max_pixels":16777217}),
            ] {
                input.evaluator_config = limits;
                self.reject(&input, "invalid_image_limits")?;
            }
        }
        let mut data = fixtures::clip(133197);
        ensure!(
            blake3::hash(&data).to_hex().as_str()
                == "7fe441464259388041ea6cdeaa0cbc95f21319456531cdd0c11fdaa095cddcaf"
        );
        let mut input = self.video_input(&data)?;
        binary(self.video.execute(&self.runtime, input.clone())?, true)?;
        data[128] ^= 1;
        self.capture(&mut input, "video/mp4", &data)?;
        binary(self.video.execute(&self.runtime, input.clone())?, false)?;
        data[128] ^= 1;
        self.capture(&mut input, "video/mp4", &data[..data.len() - 1])?;
        binary(self.video.execute(&self.runtime, input.clone())?, false)?;
        Ok(())
    }

    fn video_input(&self, data: &[u8]) -> Result<EvaluatorInput> {
        let mut input = self.template.clone();
        input.evaluator_config = json!(format!(
            "video/mp4:{}:{}",
            data.len(),
            blake3::hash(data).to_hex()
        ));
        self.capture(&mut input, "video/mp4", data)?;
        Ok(input)
    }

    /// Classify only explicit sandbox limits. Decoder failures, bad results
    /// and unexpected traps must fail the benchmark.
    fn probe(
        &self,
        runtime: &Wasm,
        guest: &PreparedEvaluator,
        input: &EvaluatorInput,
    ) -> Result<&'static str> {
        match Invocation::bind(runtime, guest, input)?.call() {
            Ok((out, _)) => {
                binary(out, true)?;
                Ok("pass")
            }
            Err(e) => match e.downcast_ref::<wasmtime::Trap>() {
                Some(wasmtime::Trap::OutOfFuel) => Ok("fuel"),
                Some(wasmtime::Trap::Interrupt) => Ok("deadline"),
                _ if e.chain().any(|cause| {
                    cause
                        .to_string()
                        .contains("forcing trap when growing memory")
                }) =>
                {
                    Ok("memory")
                }
                _ => Err(e),
            },
        }
    }

    /// Find the first passing memory tier independently of the two baseline
    /// budgets. Then verify a fuel margin and deadline on a fresh invocation.
    fn measure(
        &self,
        guest: &PreparedEvaluator,
        input: &EvaluatorInput,
        label: &str,
    ) -> Result<()> {
        let default = self.probe(&self.runtime, guest, input)?;
        let proposed = self.probe(
            &self
                .runtime
                .with_store_budgets(128 * MIB, 250_000_000, 15000)?,
            guest,
            input,
        )?;
        let encoded = input.actual.streamed_body.as_ref().unwrap().len();
        let reference = input.case_assets.first().map_or(0, |a| a.length);
        let tuned = self.probe(
            &self
                .runtime
                .with_store_budgets(64 * MIB, 5_600_000_000, 5000)?,
            guest,
            input,
        )?;
        for memory in [16, 32, 48, 64, 96, 128, 160, 192, 256, 384, 512, 1024] {
            if memory * MIB < encoded + input.case_assets.iter().map(|a| a.length).sum::<u64>() {
                continue;
            }
            let runtime = self
                .runtime
                .with_store_budgets(memory * MIB, 10_000_000_000, 60000)?;
            match self.probe(&runtime, guest, input)? {
                "memory" => continue,
                "pass" => (),
                failure => {
                    // A maximum-pixel WebP may exceed even the host fuel cap.
                    // Confirm the cause independently at the highest memory
                    // tier. A future faster guest may qualify normally.
                    ensure!(
                        label == "image/webp-8192x2048-pattern" && failure == "fuel",
                        "unexpected budget failure for {label}: {failure}"
                    );
                    let max =
                        self.runtime
                            .with_store_budgets(1024 * MIB, 10_000_000_000, 600_000)?;
                    ensure!(self.probe(&max, guest, input)? == "fuel");
                    cleanup(input);
                    println!(
                        "media_unqualified={}",
                        json!({
                            "case":label,"encoded":encoded,"reference":reference,
                            "tuned":tuned,"default":default,"proposed":proposed,
                            "failure":failure,"memory_mib":memory,"confirmed_mib":1024
                        })
                    );
                    return Ok(());
                }
            }
            binary(guest.execute(&runtime, input.clone())?, true)?;
            let mut samples = Vec::new();
            let mut fuels = Vec::new();
            for _ in 0..3 {
                let start = Instant::now();
                let (out, fuel) = Invocation::bind(&runtime, guest, input)?.call()?;
                samples.push(start.elapsed().as_micros() as u64);
                fuels.push(fuel);
                binary(out, true)?;
                cleanup(input);
            }
            let fuel = (*fuels.iter().max().unwrap() * 5 / 4).div_ceil(50_000_000) * 50_000_000;
            let deadline = (*samples.iter().max().unwrap() * 2).div_ceil(1_000_000) * 1000;
            let candidate = self.runtime.with_store_budgets(
                memory * MIB,
                fuel.min(10_000_000_000),
                deadline,
            )?;
            binary(guest.execute(&candidate, input.clone())?, true)?;
            println!(
                "media_capacity={}",
                json!({
                    "case":label,"encoded":encoded,"reference":reference,
                    "tuned":tuned,"default":default,"proposed":proposed,
                    "memory_mib":memory,"fuel":fuels,"us":samples,
                    "checked_fuel":fuel.min(10_000_000_000),"checked_ms":deadline
                })
            );
            return Ok(());
        }
        anyhow::bail!("no usable memory budget for {label}")
    }

    fn sweep(&self) -> Result<()> {
        for size in [133197, 4 << 20, MAX] {
            let data = fixtures::clip(size);
            if size == MAX {
                ensure!(
                    blake3::hash(&data).to_hex().as_str()
                        == "c62a72f43af109b3ec02f98c4d8bd72d9fa5630e150bcd38abdbfbc17d3c3526"
                );
            }
            let input = self.video_input(&data)?;
            self.measure(&self.video, &input, &format!("mp4-{size}"))?;
        }
        self.rt.block_on(async {
            let mut writer = tokio::time::timeout(
                Duration::from_secs(10),
                Writer::start("video/mp4", MAX as u64),
            )
            .await??;
            for _ in 0..MAX / BLOCK {
                writer.append(&[0; BLOCK]).await?;
            }
            ensure!(writer.append(&[1]).await.is_err());
            Ok::<_, anyhow::Error>(())
        })?;
        for media in ["image/png", "image/webp", "image/bmp"] {
            let mut shapes = vec![
                (256, 256, false),
                (512, 512, false),
                (1024, 1024, false),
                (2048, 2048, false),
            ];
            if media == "image/bmp" {
                let over = fixtures::image(media, 4096, 1366, false, false)?;
                ensure!(over.len() > MAX);
                let mut input = self.template.clone();
                let err = self.capture(&mut input, media, &over).unwrap_err();
                ensure!(
                    err.downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::FileTooLarge)
                );
                ensure!(input.actual.streamed_body.is_none());
                shapes.push((4096, 1365, false));
            } else {
                shapes.extend([(2048, 2048, true), (8192, 2048, true)]);
                if media == "image/webp" {
                    shapes.extend([(4096, 1536, false), (4096, 2048, false)]);
                }
                shapes.push((8192, 2048, false));
            }
            for (w, h, solid) in shapes {
                let mut data = fixtures::image(media, w, h, solid, false)?;
                ensure!(
                    data.len() <= MAX,
                    "{media} {w}x{h} exceeds the encoded ceiling"
                );
                if solid {
                    ensure!(
                        data.len() * 100 < w as usize * h as usize * 4,
                        "insufficient compression for {media}"
                    );
                }
                let mut input = self.template.clone();
                self.asset(&mut input, media, &data)?;
                self.capture(&mut input, media, &data)?;
                if w > 4096 || w * h > 4194304 {
                    self.reject(&input, "invalid_reference_image")?;
                    input.evaluator_config = json!({"max_dimension":8192,"max_pixels":16777216});
                }
                let label = format!(
                    "{media}-{w}x{h}-{}",
                    if solid { "solid" } else { "pattern" }
                );
                self.measure(&self.image, &input, &label)?;
                if media == "image/png" && w == 2048 && !solid {
                    fixtures::pad_png(&mut data, MAX);
                    self.capture(&mut input, media, &data)?;
                    self.measure(&self.image, &input, "image/png-2048x2048-padded")?;
                }
            }
        }
        Ok(())
    }
}

pub(in crate::evaluator_abi) fn run(input: EvaluatorInput) -> Result<()> {
    let bench = Bench::new(input)?;
    bench.checks()?;
    if std::env::var_os("VIGILO_BENCH_MEDIA_CAPACITY").is_some() {
        bench.sweep()?;
    }
    Ok(())
}
