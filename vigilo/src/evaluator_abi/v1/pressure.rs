//! Exercise verified worker file grants in real v1 stores. Use the ordinary
//! adapter as the untimed oracle. Hold the measured stores explicitly so the
//! test can inspect fuel, force epoch expiry and exchange live foreign handles
//! without adding instrumentation to the worker.
use std::{
    path::Path,
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use serde_json::json;
use vigilo::{
    response::{
        CapturedBody,
        ContentPart,
        OutputItem,
    },
    response_mapping::{
        MappedResponse,
        MappedSource,
    },
};

use super::*;
use crate::{
    context::wasm::Config,
    contracts::evaluator::stream::Writer,
    evaluator_abi::{
        PreparedEvaluator,
        current_identity,
    },
};

#[path = "media.rs"]
pub(in crate::evaluator_abi) mod media;

const MEDIA: &str = "application/octet-stream";
const BLOCK: usize = 65536;
type Input = bindings::vigilo::evaluator::types::Input;

struct Invocation {
    store: wasmtime::Store<EvaluatorHost>,
    world: bindings::EvaluatorWorld,
    input: Input,
    fuel: u64,
}
impl Invocation {
    fn bind(
        runtime: &Wasm,
        guest: &PreparedEvaluator,
        input: &EvaluatorInput,
    ) -> anyhow::Result<Self> {
        let mut store = runtime.evaluator_store()?;
        let fuel = store.get_fuel()?;
        let instance = guest.instance_pre.instantiate(&mut store)?;
        let world = bindings::EvaluatorWorld::new(&mut store, &instance)?;
        let needs = world
            .vigilo_evaluator_evaluator()
            .call_requirements(&mut store)?;
        evidence::validate(&needs, &input.actual)?;
        let mut mapped = map_input(input.clone())?;
        mapped.response_evidence = evidence::bind(store.data_mut(), &input.actual)?;
        mapped.test_case.assets =
            evidence::bind_assets(store.data_mut(), &needs, &input.case_assets)?;
        Ok(Self {
            store,
            world,
            input: mapped,
            fuel,
        })
    }
    fn call(mut self) -> anyhow::Result<(EvaluatorOutput, u64)> {
        let output = self
            .world
            .vigilo_evaluator_evaluator()
            .call_evaluate(&mut self.store, &self.input)?
            .map_err(|e| anyhow::anyhow!("guest error: {e:?}"))?;
        Ok((map_output(output)?, self.fuel - self.store.get_fuel()?))
    }
}

fn mapped(input: &EvaluatorInput, count: u8) -> EvaluatorInput {
    let mut result = input.clone();
    let body = |n| CapturedBody::new(vec![n], Some(MEDIA.into()));
    result.actual.streamed_body = None;
    result.actual.captured_body = Some(body(48));
    result.actual.mapping = Some(Arc::new(Ok(MappedResponse {
        original: body(48),
        items: Some(vec![OutputItem::Message {
            id: None,
            role: None,
            content: (49..49 + count)
                .map(|n| ContentPart {
                    media_type: MEDIA.into(),
                    source: MappedSource::Resource { body: body(n) },
                })
                .collect(),
        }]),
        status: None,
        stop_reason: None,
    })));
    result
}

#[derive(Clone, Copy)]
struct Expected {
    calls: usize,
    bytes: usize,
    handles: usize,
    complete: bool,
}
impl Expected {
    fn verify(self, out: EvaluatorOutput) -> u64 {
        assert!(
            matches!(out.outcome, EvaluatorOutcome::Completed(Measurement::Binary { value }) if value == self.complete)
        );
        let handle = out.metadata[0].as_u64().unwrap();
        assert_eq!(
            out.metadata,
            json!([handle, self.calls, self.bytes, self.handles])
        );
        handle
    }
}

fn cleanup(input: &EvaluatorInput) {
    for asset in &input.case_assets {
        assert_eq!(
            Arc::strong_count(&asset.reader),
            1,
            "guest retained a file grant"
        );
    }
}

pub(in crate::evaluator_abi) fn run(mut input: EvaluatorInput) -> anyhow::Result<()> {
    // Synchronous WASI calls must run outside the Tokio driver.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let full = std::env::var_os("VIGILO_BENCH_WASM_RESOURCES").is_some();
    let size = if full { 16 << 20 } else { 1 << 20 };
    let bytes = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../target/wasm32-wasip2/release/resource_pressure_fixture.wasm"),
    )?;
    let config = Config {
        max_memory_bytes: 128 << 20,
        fuel_per_evaluation: 250_000_000,
        timeout_ms: 15000,
        ..Config::default()
    };
    let runtime = Wasm::new(config)?;
    let guest = PreparedEvaluator::compile(&runtime, &bytes, &current_identity())?;
    let (grants, requests) = rt.block_on(async {
        let requirements = guest.asset_requirements(&runtime).await?;
        let mut writer = Writer::start(MEDIA, size as u64).await?;
        let block = vec![48; BLOCK];
        for _ in 0..size / BLOCK {
            writer.append(&block).await?;
        }
        input.actual.streamed_body = Some(writer.finish().await?);
        crate::case_reader::capacity_grants(size, requirements).await
    })?;
    input.case_assets = grants;
    assert_eq!(requests(), 49);
    let first = Expected {
        calls: 5 * size / BLOCK + 44,
        bytes: 5 * size,
        handles: 49,
        complete: true,
    };
    let twice = Expected {
        calls: first.calls * 2,
        bytes: first.bytes * 2,
        ..first
    };
    let handles = Expected {
        calls: 4 * size / BLOCK + 44 + 16,
        bytes: 4 * size + 16,
        handles: 64,
        complete: true,
    };
    handles.verify(guest.execute(&runtime, mapped(&input, 15))?);
    let error = guest.execute(&runtime, mapped(&input, 16)).unwrap_err();
    assert!(
        error.to_string().contains("asset resource limit exceeded"),
        "{error}"
    );
    cleanup(&input);

    // Separate retained byte admission from guest fuel and linear memory.
    // Only the memory setting varies from the ordinary CLI defaults.
    for limit in [
        Config::default().max_memory_bytes,
        first.bytes as u64 - 1,
        first.bytes as u64,
    ] {
        let baseline = Wasm::new(Config {
            max_memory_bytes: limit,
            ..Config::default()
        })?;
        let probe = PreparedEvaluator::compile(&baseline, &bytes, &current_identity())?;
        let result = probe.execute(&baseline, input.clone());
        if limit < first.bytes as u64 {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("asset resource limit exceeded"),
                "{error}"
            );
        } else {
            first.verify(result?);
            input.evaluator_config = json!("twice");
            twice.verify(probe.execute(&baseline, input.clone())?);
            input.evaluator_config = json!("once");
        }
        cleanup(&input);
    }
    input.evaluator_config = json!("trap");
    let error = guest.execute(&runtime, input.clone()).unwrap_err();
    assert!(error.to_string().contains("trapped in wasm"), "{error}");
    cleanup(&input);
    input.evaluator_config = json!("once");
    for trap in [wasmtime::Trap::OutOfFuel, wasmtime::Trap::Interrupt] {
        let mut invocation = Invocation::bind(&runtime, &guest, &input)?;
        if trap == wasmtime::Trap::OutOfFuel {
            invocation.store.set_fuel(0)?;
        } else {
            invocation.store.set_epoch_deadline(0);
        }
        let error = invocation.call().unwrap_err();
        assert_eq!(
            error.downcast_ref::<wasmtime::Trap>(),
            Some(&trap),
            "{error:?}"
        );
        cleanup(&input);
    }
    let previous = first.verify(guest.execute(&runtime, input.clone())?);
    input.evaluator_config = json!(previous);
    assert_ne!(
        previous,
        first.verify(guest.execute(&runtime, input.clone())?)
    );

    let mut modes = vec![("once", first), ("twice", twice)];
    if full {
        let fragments = 5 * size / (BLOCK / 2) + 44;
        modes.push((
            "fragment",
            Expected {
                calls: 4096,
                bytes: 5 * size + (4096 - fragments) * (BLOCK / 2),
                complete: false,
                ..first
            },
        ));
        modes.push((
            "repeat",
            Expected {
                calls: 4096,
                bytes: 4096 * BLOCK,
                complete: false,
                ..first
            },
        ));
    }
    for (mode, expected) in modes {
        input.evaluator_config = json!(mode);
        expected.verify(guest.execute(&runtime, input.clone())?);
        cleanup(&input);
        if full {
            let mut times = vec![];
            let mut fuels = vec![];
            for _ in 0..3 {
                let start = Instant::now();
                let (output, fuel) = Invocation::bind(&runtime, &guest, &input)?.call()?;
                times.push(start.elapsed().as_micros());
                fuels.push(fuel);
                expected.verify(output);
                cleanup(&input);
            }
            println!(
                "wasm_pressure={}",
                json!({"mode":mode,"calls":expected.calls,"bytes":expected.bytes,"us":times,"fuel":fuels})
            );
        }
    }
    input.evaluator_config = json!("once");
    for round in 0..if full { 4 } else { 1 } {
        let lanes = if full { 8 } else { 2 };
        let mut invocations = vec![];
        for _ in 0..lanes {
            invocations.push((
                rt.block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(10),
                        runtime.acquire_evaluation_permit(),
                    )
                    .await
                })??,
                Invocation::bind(&runtime, &guest, &input)?,
            ));
        }
        let ids: Vec<_> = invocations
            .iter()
            .map(|(_, i)| i.input.test_case.assets[0].resource)
            .collect();
        for (n, (_, i)) in invocations.iter_mut().enumerate() {
            i.input.evaluator_config_json = ids[(n + 1) % lanes].to_string();
        }
        let start = Instant::now();
        let outputs = std::thread::scope(|scope| {
            invocations
                .into_iter()
                .map(|(permit, invocation)| {
                    scope.spawn(move || {
                        let _permit = permit;
                        invocation.call()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<anyhow::Result<Vec<_>>>()
        })?;
        let us = start.elapsed().as_micros();
        for ((output, _), id) in outputs.into_iter().zip(ids) {
            assert_eq!(first.verify(output), id);
        }
        cleanup(&input);
        if round > 0 {
            println!(
                "wasm_parallel={}",
                json!({"lanes":lanes,"us":us,"calls":lanes*first.calls,"bytes":lanes*first.bytes})
            );
        }
    }
    assert_eq!(requests(), 49, "guest reads reached storage");
    drop(input);
    if full {
        // Only the isolated benchmark owns the whole response pool. A leaked
        // store would prevent the last writer from acquiring its permit.
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let mut writers = vec![];
                for _ in 0..4 {
                    writers.push(Writer::start(MEDIA, 1).await?);
                }
                Ok::<_, std::io::Error>(())
            })
            .await
        })??;
    }
    Ok(())
}
