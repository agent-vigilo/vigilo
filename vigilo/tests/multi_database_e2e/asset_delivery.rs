//! Opt-in delivery measurements on the disposable distributed stack. Check the
//! exact multipart wire representation independently of the production encoder.
//! Every measured batch must match the untimed oracle, including Ceph traffic,
//! attempt identity, retained ranges and the binary result of the real guest.

use super::*;

const SIZE: usize = 128 * 1024;
const PROMPT: &str = "Echo exactly — café";
const POLICY: &str = "single-default";
const BINARY: &str = "application/octet-stream";
const PRIVATE: &str = "private-reference";
const TYPES: [&str; 6] = [
    "image/png",
    "video/mp4",
    "application/pdf",
    "audio/wav",
    BINARY,
    "application/vnd.example+binary",
];

/// Equal-size files isolate wire and capture costs from codec and size changes.
fn payload(media: &str, size: usize) -> Vec<u8> {
    match media {
        "video/mp4" => {
            video::clip((size - include_bytes!("../fixtures/media/pattern.mp4").len()) as u32)
        }
        "image/png" => png(32, Some(size)).expect("fixed-size PNG"),
        "audio/wav" => {
            let mut out = b"RIFF".to_vec();
            out.extend_from_slice(&((size - 8) as u32).to_le_bytes());
            out.extend_from_slice(b"WAVEfmt ");
            // 16-byte PCM header, mono, 8 kHz, two bytes per sample.
            for n in [16_u32, 0x00010001, 8000, 16000, 0x00100002] {
                out.extend_from_slice(&n.to_le_bytes());
            }
            out.extend_from_slice(b"data");
            out.extend_from_slice(&((size - 44) as u32).to_le_bytes());
            out.resize(size, 0);
            out
        }
        "application/pdf" => {
            let mut pdf = String::from("%PDF-1.4\n");
            let mut index = String::from("xref\n0 4\n0000000000 65535 f \n");
            for (i, obj) in [
                "Catalog /Pages 2 0 R",
                "Pages /Kids [3 0 R] /Count 1",
                "Page /Parent 2 0 R /MediaBox [0 0 100 100] /Resources << >>",
            ]
            .iter()
            .enumerate()
            {
                index.push_str(&format!("{:010} 00000 n \n", pdf.len()));
                pdf.push_str(&format!("{} 0 obj\n<< /Type {obj} >>\nendobj\n", i + 1));
            }
            let tail = format!(
                "{index}trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n{0:010}\n%%EOF\n",
                0
            );
            let offset = size - tail.len();
            let mut bytes = pdf.into_bytes();
            bytes.resize(offset - 1, b' ');
            bytes.push(b'\n');
            bytes.extend_from_slice(
                tail.replace("startxref\n0000000000", &format!("startxref\n{offset:010}"))
                    .as_bytes(),
            );
            bytes
        }
        _ => (0..size).map(|i| i as u8).collect(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Raw,
    Multipart,
    Duplicate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    None,
    Oversize,
    Interrupted,
    Overflow,
    WrongType,
}

#[derive(Clone)]
struct Trial {
    media: &'static str,
    data: Arc<Vec<u8>>,
    shape: Shape,
    streamed: bool,
    fault: Fault,
}

impl Trial {
    fn count(&self) -> usize {
        if self.fault != Fault::None {
            1
        } else if self.data.len() > SIZE {
            2
        } else {
            8
        }
    }

    fn expected(&self, boundary: &str) -> Vec<u8> {
        if self.shape == Shape::Raw {
            return self.data.as_ref().clone();
        }
        let mut out = Vec::new();
        for key in ["file", "repeat"] {
            write!(out,"--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"; filename=\"file\"\r\nContent-Type: {}\r\n\r\n",self.media).unwrap();
            out.extend_from_slice(&self.data);
            out.extend_from_slice(b"\r\n");
            if self.shape != Shape::Duplicate {
                break;
            }
        }
        write!(out,"--{boundary}\r\nContent-Disposition: form-data; name=\"text\"\r\nContent-Type: text/plain\r\n\r\n{PROMPT}\r\n--{boundary}--\r\n").unwrap();
        out
    }

    fn handle(&self, mut socket: std::net::TcpStream) -> anyhow::Result<()> {
        socket.set_nonblocking(false)?;
        socket.set_read_timeout(Some(Duration::from_secs(10)))?;
        socket.set_write_timeout(Some(Duration::from_secs(10)))?;
        let (head, bytes) = read_agent_bytes(&mut socket)?;
        ensure!(
            head.starts_with("POST /echo ")
                && !head.contains(PRIVATE)
                && !head.to_lowercase().contains("x-vigilo-")
        );
        let mut types = head
            .lines()
            .filter_map(|s| s.split_once(':'))
            .filter(|(k, _)| k.eq_ignore_ascii_case("content-type"));
        let content = types.next().context("no Content-Type")?.1.trim();
        ensure!(types.next().is_none());
        let boundary = if self.shape == Shape::Raw {
            ensure!(content == self.media);
            ""
        } else {
            let b = content
                .strip_prefix("multipart/form-data; boundary=")
                .context("no boundary")?;
            ensure!(b.len() == 32 && b.bytes().all(|b| b.is_ascii_hexdigit()));
            b
        };
        ensure!(
            bytes == self.expected(boundary),
            "unexpected request bytes or private data"
        );
        let length = self.data.len() + usize::from(self.fault == Fault::Overflow);
        if self.fault == Fault::WrongType {
            // Buffered clients collect before checking type. Send a complete
            // response so a transport failure cannot mask the type rejection.
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")?;
            return Ok(());
        }
        let media = self.media;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
        )?;
        if self.fault == Fault::Interrupted {
            socket.write_all(&self.data[..length / 2])?;
        } else {
            socket.write_all(&self.data)?;
            if self.fault == Fault::Overflow {
                socket.write_all(&[42])?;
            }
        }
        Ok(())
    }

    fn submit(&self, campaign: &Campaign<'_>, url: &str, wire: usize) -> anyhow::Result<Uuid> {
        let mut profile: Value = serde_yaml::from_str(&profile_yaml(
            "delivery",
            url,
            "fixture/response-resource:0.1.0",
        ))?;
        let h = &mut profile["harness"];
        h["http"]["max_request_bytes"] = json!(wire - usize::from(self.fault == Fault::Oversize));
        h["http"]["max_response_bytes"] = json!(self.data.len());
        h["request"] = match self.shape {
            Shape::Raw => json!({"media_type":self.media,"source":"assets.input.source"}),
            Shape::Multipart => {
                json!({"media_type":"multipart/form-data","mapping":{"file":"assets.input.source","text":"input.prompt"}})
            }
            Shape::Duplicate => {
                json!({"media_type":"multipart/form-data","mapping":{"file":"assets.input.source","repeat":"assets.input.source","text":"input.prompt"}})
            }
        };
        h["response"] = json!({"media_type":self.media});
        if self.streamed {
            h["response"]["capture"] = json!("streamed");
        }
        let binding = &mut profile["case_groups"][0]["evaluators"][0];
        binding["normalization"] = json!({"method":"binary","false_score":0.0,"true_score":1.0});
        binding["config"] = json!(format!(
            "{}:{}:{}",
            self.media,
            self.data.len(),
            blake3::hash(&self.data).to_hex()
        ));
        let mut dataset: Value =
            serde_yaml::from_str(&dataset_yaml(self.count(), CaseMode::Passing))?;
        for case in dataset["cases"].as_array_mut().unwrap() {
            case["input"] = json!({"prompt":PROMPT});
            case["expected"] = json!({"label":PRIVATE});
            case["assets"] = json!({
              "input":{"source":{"path":"source.bin","media_type":self.media}},
              "expected":{"secret":{"path":PRIVATE,"media_type":BINARY}}
            });
        }
        let profile_file = campaign.directory.join("profile.yaml");
        let dataset_file = campaign.directory.join("dataset.yaml");
        fs::write(&profile_file, serde_yaml::to_string(&profile)?)?;
        fs::write(&dataset_file, serde_yaml::to_string(&dataset)?)?;
        fs::write(campaign.directory.join("source.bin"), self.data.as_slice())?;
        fs::write(campaign.directory.join(PRIVATE), PRIVATE)?;
        let created = run_vigilo_json(
            &campaign.cluster.config,
            PRIMARY_ALIAS,
            POLICY,
            [
                "--config",
                path_arg(campaign.config)?,
                "run",
                "create",
                "--profile-file",
                path_arg(&profile_file)?,
                "--dataset-file",
                path_arg(&dataset_file)?,
            ],
        )?;
        Ok(serde_json::from_value(created["data"]["run_id"].clone())?)
    }
}

impl Trial {
    /// Observe the listener until the worker exits, including on a zero-send
    /// failure. Never treat a missing request as success after a timeout.
    async fn worker(
        &self,
        cfg: &IntegrationConfig,
        listener: tokio::net::TcpListener,
    ) -> anyhow::Result<()> {
        let mut child = tokio::process::Command::from(runtime_command(
            cfg,
            PRIMARY_ALIAS,
            POLICY,
            &["worker", "once"],
        ))
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
        let expected = if self.fault == Fault::Oversize {
            0
        } else {
            self.count()
        };
        let mut calls = 0;
        let mut handlers = JoinSet::new();
        loop {
            tokio::select! {
                status = child.wait() => {
                    ensure!(status?.success(), "worker failed");
                    break;
                }
                incoming = listener.accept() => {
                    let socket = incoming?.0.into_std()?;
                    calls += 1;
                    ensure!(calls <= expected, "unexpected delivery");
                    let trial = self.clone();
                    handlers.spawn_blocking(move || trial.handle(socket));
                }
            }
        }
        while let Some(result) = handlers.join_next().await {
            result??;
        }
        ensure!(
            calls == expected,
            "received {calls} requests instead of {expected}"
        );
        ensure!(
            matches!(listener.into_std()?.accept(),Err(e) if e.kind()==std::io::ErrorKind::WouldBlock)
        );
        Ok(())
    }

    async fn run(
        &self,
        campaign: &Campaign<'_>,
        client: &aws_sdk_s3::Client,
        round: usize,
    ) -> anyhow::Result<()> {
        let f = campaign.cluster;
        let gateway = &campaign.gateway;
        // The random production delimiter is always 32 hex digits.
        let wire = self.expected(&"0".repeat(32)).len();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let run = self.submit(
            campaign,
            &format!("http://{}/echo", listener.local_addr()?),
            wire,
        )?;
        run_vigilo_ok(&f.config, PRIMARY_ALIAS, POLICY, ["coordinator", "once"])?;
        let before = gateway.sample().await?;
        let started = Instant::now();
        timeout(Duration::from_secs(90), self.worker(&f.config, listener)).await??;
        let worker = started.elapsed();
        let after = gateway.sample().await?;
        let success = self.fault == Fault::None;
        // Eight 128 KiB members fit in one pack. Each 4 MiB response fills
        // a pack on its own. Streamed files always have their own object.
        let puts = if !success {
            0
        } else if self.streamed || self.data.len() == 4194304 {
            self.count()
        } else {
            1
        };
        let total = if success {
            self.count() * self.data.len()
        } else {
            0
        };
        ensure!(
            after[0] == before[0] + puts as u64
                && after[1] == before[1] + total as u64
                && after[4] == before[4],
            "unexpected writes: {before:?} -> {after:?}"
        );
        let gets = after[2].checked_sub(before[2]).context("GET reset")?;
        let read = after[3].checked_sub(before[3]).context("byte reset")? + gateway.gap * gets;
        ensure!(gets > puts as u64 && read > total as u64);
        let status =
            drive_run_to_status(f, "delivery", PRIMARY_ALIAS, POLICY, run, "completed").await?;
        ensure!(
            status["data"]["gate_status"] == if success { "pass" } else { "fail" },
            "unexpected gate {status}"
        );
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM response_uploads WHERE run_id=$1")
                .bind(run)
                .fetch_one(&f.primary)
                .await?;
        ensure!(pending == 0);
        let rows = sqlx::query_as::<_, (i32, Uuid, Value, Value, Option<bool>, i32)>(
            "SELECT (e.case_metadata->>'ordinal')::int,a.id,a.response_evidence,a.outcome_summary,
                    r.raw_boolean,a.attempt_no
             FROM execution_attempts a JOIN executions e ON (a.run_id,a.run_shard,a.execution_id)=(e.run_id,e.run_shard,e.id)
             LEFT JOIN evaluator_results r ON (r.run_id,r.run_shard,r.execution_id,r.attempt_id)=(a.run_id,a.run_shard,a.execution_id,a.id)
             WHERE a.run_id=$1 ORDER BY 1"
        )
        .bind(run)
        .fetch_all(&f.primary)
        .await?;
        ensure!(
            rows.len() == self.count(),
            "wrong attempt count {}",
            rows.len()
        );
        let mut archive = Archive {
            client: client.clone(),
            bucket: std::env::var("VIGILO_BLOB_TEST_BUCKET")?,
            prefix: toml::from_str::<toml::Value>(&campaign.source)?["prefix"]
                .as_str()
                .context("prefix")?
                .into(),
            members: Vec::new(),
            versions: Default::default(),
        };
        let mut latencies = Vec::new();
        let mut offsets = std::collections::BTreeSet::new();
        let digest = blake3::hash(&self.data).to_hex().to_string();
        for (ordinal, (index, id, packet, summary, score, attempt)) in rows.into_iter().enumerate()
        {
            ensure!(index == ordinal as i32 && attempt == 1);
            ensure!(
                packet["provenance"]["attempt_id"] == json!(id)
                    && packet["provenance"]["run_id"] == json!(run)
            );
            if !success {
                let kind = match self.fault {
                    Fault::Oversize | Fault::Overflow => "body_limit",
                    Fault::Interrupted => "transport",
                    Fault::WrongType => "invalid_response",
                    Fault::None => unreachable!(),
                };
                ensure!(
                    summary["agent_failure"]["kind"] == kind,
                    "unexpected failure: {}",
                    summary["agent_failure"]
                );
                ensure!(
                    score.is_none()
                        && packet.get("location").is_none()
                        && packet["original_length"].is_null()
                        && packet["original_hash"].is_null()
                        && packet["payload_hash"] == blake3::hash(&[]).to_hex().as_str()
                );
                continue;
            }
            let loc = &packet["location"];
            ensure!(
                score == Some(true)
                    && packet["content_type"] == self.media
                    && packet["original_length"] == self.data.len()
                    && packet["original_hash"] == digest
            );
            ensure!(loc["streamed"] == self.streamed && loc["length"] == self.data.len());
            let key = loc["object"]["key"].as_str().context("key")?.to_owned();
            let version = loc["object"]["revision"]["id"]
                .as_str()
                .context("version")?
                .to_owned();
            let offset = loc["offset"].as_u64().context("offset")?;
            ensure!(
                offset % self.data.len() as u64 == 0
                    && offset < (total / puts) as u64
                    && offsets.insert((key.clone(), offset))
            );
            ensure!(loc["object"]["byte_count"] == total / puts);
            if let Some(prev) = archive.versions.insert(key, version.clone()) {
                ensure!(prev == version);
            }
            archive.members.push(packet);
            latencies.push(
                summary["agent_invocation"]["latency_ms"]
                    .as_u64()
                    .context("agent time")?,
            );
        }
        if !success {
            return Ok(());
        }
        ensure!(archive.versions.len() == puts);
        // One version-specific range per attempt, without touching adjacent
        // members. Keep this phase separate from worker verification traffic.
        let before = gateway.sample().await?;
        let mut single = Vec::new();
        for index in 0..self.count() {
            let start = Instant::now();
            archive.fetch(index, &self.data).await?;
            single.push(start.elapsed().as_micros() as u64);
        }
        gateway
            .check(before, 0, 0, self.count() as u64, total as u64)
            .await?;
        if round > 0 {
            println!(
                "asset_delivery={}",
                json!({
                    "round":round,"media":self.media,"request":format!("{:?}",self.shape),"streamed":self.streamed,
                    "attempts":self.count(),"request_bytes":wire,"response_bytes":self.data.len(),
                    "worker_us":worker.as_micros() as u64,"http_ms":latencies,"puts":puts,"written":total,
                    "worker_gets":gets,"worker_read":read,"single_us":single
                })
            );
        }
        Ok(())
    }
}

pub(in super::super) async fn qualify(
    cluster: &E2eFixture,
    config: &Path,
    directory: &Path,
    id: &str,
) -> anyhow::Result<()> {
    let mut gateway = Gateway { id, gap: 0 };
    let client = hosted::storage_client().await?;
    gateway
        .calibrate(&client, &std::env::var("VIGILO_BLOB_TEST_BUCKET")?)
        .await?;
    let campaign = Campaign {
        cluster,
        config,
        directory,
        gateway,
        source: fs::read_to_string(std::env::var("VIGILO_STORAGE_CONFIG")?)?,
    };
    let mut trials = Vec::new();
    for media in TYPES {
        let data = Arc::new(payload(media, SIZE));
        ensure!(data.len() == SIZE);
        for streamed in [false, true] {
            for shape in [Shape::Raw, Shape::Multipart, Shape::Duplicate] {
                if media != BINARY && shape != Shape::Duplicate {
                    continue;
                }
                trials.push(Trial {
                    media,
                    data: data.clone(),
                    shape,
                    streamed,
                    fault: Fault::None,
                });
            }
        }
    }
    for streamed in [false, true] {
        let data = Arc::new(payload(BINARY, 4194304));
        trials.push(Trial {
            media: BINARY,
            data,
            shape: Shape::Raw,
            streamed,
            fault: Fault::None,
        });
    }
    for fault in [
        Fault::Oversize,
        Fault::Interrupted,
        Fault::Overflow,
        Fault::WrongType,
    ] {
        for trial in trials.iter().filter(|t| {
            t.media == BINARY
                && t.data.len() == SIZE
                && (fault == Fault::Oversize || t.shape == Shape::Duplicate)
        }) {
            let trial = Trial {
                fault,
                ..trial.clone()
            };
            Box::pin(trial.run(&campaign, &client, 0))
                .await
                .with_context(|| {
                    format!(
                        "negative {fault:?} {:?} streamed={}",
                        trial.shape, trial.streamed
                    )
                })?;
        }
    }
    println!("asset delivery negative checks passed");
    for round in 0..=3 {
        for trial in &trials {
            Box::pin(trial.run(&campaign, &client, round))
                .await
                .with_context(|| {
                    format!(
                        "round {round} {} {:?} streamed={} bytes={}",
                        trial.media,
                        trial.shape,
                        trial.streamed,
                        trial.data.len()
                    )
                })?;
        }
        println!("asset delivery round {round} verified");
        trials.reverse();
    }
    Ok(())
}
