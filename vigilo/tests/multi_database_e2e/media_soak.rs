//! Opt-in, isolated Ceph qualification. The regular five-case oracle runs
//! first. Each measured worker drains two chunks, then an independent worker
//! scores the exact archived ranges under new attempt identities. No timings
//! are acceptance thresholds. All resources belong to the disposable suite.

use anyhow::{
    Context,
    ensure,
};
use tokio::{
    io::AsyncWriteExt,
    task::JoinSet,
    time::{
        Instant,
        timeout,
    },
};
use tokio_util::sync::CancellationToken;
use vigilo::operations::{
    Client,
    Config,
    placement::{
        PlacementClient,
        RunStorageAction,
        RunStorageTransfer,
    },
};

use super::*;

#[path = "asset_capacity.rs"]
pub(super) mod capacity;
#[path = "asset_delivery.rs"]
pub(super) mod delivery;
#[path = "asset_saturation.rs"]
pub(super) mod saturation;

const CASES: usize = 120;
const DEADLINE: Duration = Duration::from_secs(300);

/// Read the owned gateway outside each timed phase. Ceph builds differ
/// by one reported byte per GET, so calibrate before inspecting the workload.
struct Gateway<'a> {
    id: &'a str,
    gap: u64,
}

impl Gateway<'_> {
    async fn sample(&self) -> anyhow::Result<[u64; 5]> {
        ensure!(self.id.len() == 64 && self.id.bytes().all(|b| b.is_ascii_hexdigit()));
        let script = r#"
import glob,json,subprocess
socket,=glob.glob('/run/ceph/ceph-client.rgw.dev.*.asok')
stats=json.loads(subprocess.check_output(['ceph','daemon',socket,'perf','dump'],timeout=10))['rgw_op']
print(json.dumps([stats[k] for k in ('put_obj_ops','put_obj_bytes','get_obj_ops','get_obj_bytes','del_obj_ops')]))
"#;
        let output = timeout(
            Duration::from_secs(15),
            tokio::process::Command::new("docker")
                .args(["exec", self.id, "python3.12", "-c", script])
                .kill_on_drop(true)
                .output(),
        )
        .await??;
        ensure!(output.status.success(), "gateway counter sample failed");
        Ok(serde_json::from_slice(&output.stdout)?)
    }

    async fn check(
        &self,
        before: [u64; 5],
        puts: u64,
        written: u64,
        gets: u64,
        read: u64,
    ) -> anyhow::Result<()> {
        let after = self.sample().await?;
        let reported = read
            .checked_sub(self.gap * gets)
            .context("invalid GET calibration")?;
        let expected = [puts, written, gets, reported, 0];
        for i in 0..5 {
            ensure!(
                after[i].checked_sub(before[i]) == Some(expected[i]),
                "gateway mismatch (PUT, bytes, GET, bytes, DELETE): {before:?} -> {after:?}, expected {expected:?}"
            );
        }
        Ok(())
    }

    async fn calibrate(&mut self, client: &aws_sdk_s3::Client, bucket: &str) -> anyhow::Result<()> {
        for size in [8, 131073] {
            let key = format!("runtime-tests/calibration/{}", Uuid::new_v4());
            let before = self.sample().await?;
            let bytes = vec![42; size];
            client
                .put_object()
                .bucket(bucket)
                .key(&key)
                .if_none_match("*")
                .body(bytes.clone().into())
                .send()
                .await?;
            let actual = client
                .get_object()
                .bucket(bucket)
                .key(&key)
                .send()
                .await?
                .body
                .collect()
                .await?
                .into_bytes();
            ensure!(actual == bytes);
            let reported = self.sample().await?[3]
                .checked_sub(before[3])
                .context("gateway reset")?;
            let gap = (size as u64)
                .checked_sub(reported)
                .context("gateway excess bytes")?;
            ensure!(
                gap <= 1 && (size == 8 || self.gap == gap),
                "unexpected gateway GET convention"
            );
            self.gap = gap;
            self.check(before, 1, size as u64, 1, size as u64).await?;
        }
        Ok(())
    }
}

struct Archive {
    client: aws_sdk_s3::Client,
    bucket: String,
    prefix: String,
    members: Vec<Value>,
    versions: std::collections::BTreeMap<String, String>,
}

impl Archive {
    async fn fetch(&self, index: usize, expected: &[u8]) -> anyhow::Result<Vec<u8>> {
        let member = &self.members[index];
        let location = &member["location"];
        let key = location["object"]["key"].as_str().context("missing key")?;
        let version = self
            .versions
            .get(key)
            .context("missing archived version")?
            .as_str();
        let offset = location["offset"].as_u64().context("missing offset")?;
        let length = location["length"].as_u64().context("missing length")?;
        ensure!(length == expected.len() as u64);
        let end = offset + length - 1;
        let reply = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(format!("{}/{key}", self.prefix))
            .version_id(version)
            .range(format!("bytes={offset}-{end}"))
            .send()
            .await?;
        ensure!(reply.version_id() == Some(version));
        ensure!(reply.content_length() == Some(length as i64));
        let size = location["object"]["byte_count"]
            .as_u64()
            .context("missing size")?;
        ensure!(reply.content_range() == Some(format!("bytes {offset}-{end}/{size}").as_str()));
        let body = reply.body.collect().await?.into_bytes();
        ensure!(
            body.as_ref() == expected
                && member["payload_hash"] == blake3::hash(&body).to_hex().as_str()
        );
        Ok(body.to_vec())
    }
}

async fn deliver(
    socket: std::net::TcpStream,
    media: &'static str,
    data: Arc<Vec<u8>>,
    archive: Option<Arc<Archive>>,
    pair: Option<Arc<tokio::sync::Barrier>>,
    active: Arc<std::sync::atomic::AtomicUsize>,
    peak: Arc<std::sync::atomic::AtomicUsize>,
) -> anyhow::Result<usize> {
    let (stream, index) = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let mut socket = socket;
        socket.set_nonblocking(false)?;
        socket.set_read_timeout(Some(Duration::from_secs(10)))?;
        let request = read_agent_request(&mut socket)?;
        let index: usize = request
            .split_once("case ")
            .context("missing case")?
            .1
            .split_once(':')
            .context("missing ordinal")?
            .0
            .parse()?;
        ensure!(index < CASES && request.contains(&format!("return {media}")));
        socket.set_nonblocking(true)?;
        Ok((socket, index))
    })
    .await??;
    let mut stream = tokio::net::TcpStream::from_std(stream)?;
    peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
    if let Some(pair) = pair {
        timeout(Duration::from_secs(15), pair.wait()).await?;
    }
    let replay;
    let body = if let Some(archive) = archive {
        replay = archive.fetch(index, &data).await?;
        replay.as_slice()
    } else {
        data.as_slice()
    };
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    for chunk in body.chunks(65536) {
        stream.write_all(chunk).await?;
    }
    active.fetch_sub(1, Ordering::SeqCst);
    Ok::<_, anyhow::Error>(index)
}

/// Serve bounded concurrent requests. Pair the first two before writing to
/// prove overlap independently of loopback speed. Require every ordinal once.
async fn serve(
    listener: tokio::net::TcpListener,
    media: &'static str,
    data: Arc<Vec<u8>>,
    archive: Option<Arc<Archive>>,
) -> anyhow::Result<usize> {
    let mut handlers = JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut seen = [false; CASES];
    let mut accepted = 0;
    while accepted < CASES || !handlers.is_empty() {
        tokio::select! {
            result = handlers.join_next(), if !handlers.is_empty() => {
                let index: usize = result.unwrap()??;
                ensure!(!std::mem::replace(&mut seen[index], true), "duplicate agent request");
            }
            connection = listener.accept(), if accepted < CASES && handlers.len() < 16 => {
                let socket = connection?.0.into_std()?;
                let pair = (accepted < 2).then(|| barrier.clone());
                accepted += 1;
                handlers.spawn(deliver(
                    socket, media, data.clone(), archive.clone(), pair, active.clone(), peak.clone(),
                ));
            }
        }
    }
    ensure!(seen.into_iter().all(|v| v) && peak.load(Ordering::SeqCst) >= 2);
    Ok(peak.load(Ordering::SeqCst))
}

/// Count open files in the worker's private temporary directory, including
/// anonymous capture files. A file may close between enumeration and stat.
fn spool_files(pid: u32, dir: &Path) -> anyhow::Result<impl Iterator<Item = u64>> {
    let mut files = std::collections::BTreeMap::new();
    for entry in fs::read_dir(format!("/proc/{pid}/fd"))? {
        let path = entry?.path();
        if let Ok(name) = fs::read_link(&path)
            && name.starts_with(dir)
            && let Ok(metadata) = fs::metadata(&path)
            && metadata.is_file()
        {
            files.insert(name, metadata.len());
        }
    }
    Ok(files.into_values())
}

fn spool_bytes(pid: u32, dir: &Path) -> anyhow::Result<u64> {
    Ok(spool_files(pid, dir)?.sum())
}

struct Campaign<'a> {
    cluster: &'a E2eFixture,
    config: &'a Path,
    directory: &'a Path,
    gateway: Gateway<'a>,
    source: String,
}

impl Campaign<'_> {
    async fn run(
        &self,
        name: &str,
        media: &'static str,
        streamed: bool,
        data: Arc<Vec<u8>>,
        archive: Option<Arc<Archive>>,
    ) -> anyhow::Result<(Uuid, Vec<Value>)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/v1/agent/invoke", listener.local_addr()?);
        let run = submit(
            self.cluster,
            self.config,
            self.directory,
            name,
            &url,
            media,
            streamed,
            &data,
            CASES,
        )?;
        let cfg = &self.cluster.config;
        run_vigilo_ok(
            cfg,
            PRIMARY_ALIAS,
            "single-default",
            ["coordinator", "once"],
        )?;
        let db = &self.cluster.primary;
        let chunks: i64 = sqlx::query_scalar("SELECT count(*) FROM run_chunks WHERE run_id=$1")
            .bind(run)
            .fetch_one(db)
            .await?;
        ensure!(chunks == 2, "expected two admitted chunks, got {chunks}");
        let mut owner: toml::Value = toml::from_str(&self.source)?;
        let proxy =
            recovery::storage_proxy::Proxy::start(owner["endpoint"].as_str().unwrap().into())
                .await?;
        owner
            .as_table_mut()
            .context("missing owner config")?
            .insert(
                "read_endpoint_variable".into(),
                toml::Value::String("VIGILO_E2E_INPUT_ENDPOINT".into()),
            );
        let binding = self.directory.join("input.toml");
        fs::write(&binding, toml::to_string(&owner)?)?;
        let mut system: toml::Value = toml::from_str(&fs::read_to_string(
            cfg.system_file.as_ref().unwrap().path(),
        )?)?;
        system["services"]["storage"]["runs"]["binding_file"] =
            toml::Value::String(path_arg(&binding)?.into());
        let system_file = self.directory.join("worker.toml");
        fs::write(&system_file, toml::to_string(&system)?)?;
        let spool = tempfile::tempdir_in(self.directory)?;
        let mut command = tokio::process::Command::from(runtime_command(
            cfg,
            PRIMARY_ALIAS,
            "single-default",
            &["worker", "start", "--max-inflight-chunks", "2"],
        ));
        command
            .env("VIGILO_SYSTEM_CONFIG", system_file)
            .env("TMPDIR", spool.path())
            .env("VIGILO_E2E_INPUT_ENDPOINT", &proxy.endpoint)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::null());
        let replay = archive.is_some();
        let before = self.gateway.sample().await?;
        let start = Instant::now();
        let mut child = command.spawn()?;
        let pid = child.id().unwrap();
        let mut rss = 0;
        let mut disk = 0;
        let monitor = async {
            let mut tick = 0;
            loop {
                ensure!(child.try_wait()?.is_none(), "resident worker exited");
                rss = rss.max(
                    worker_storage::rss_high_water_kib(pid)
                        .context("Linux worker RSS unavailable")?,
                );
                disk = disk.max(spool_bytes(pid, spool.path())?);
                if tick == 0 {
                    if run_chunk_status_count(db, run, "completed").await? == chunks {
                        break;
                    }
                    let error: Option<String> = sqlx::query_scalar(
                        "SELECT last_error_message FROM executions
                         WHERE run_id=$1 AND last_error_message IS NOT NULL LIMIT 1",
                    )
                    .bind(run)
                    .fetch_optional(db)
                    .await?;
                    if let Some(error) = error {
                        anyhow::bail!("worker case failed: {error}");
                    }
                }
                tick = (tick + 1) % 10;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        };
        let measured = timeout(DEADLINE, async {
            tokio::try_join!(
                monitor,
                Box::pin(serve(listener, media, data.clone(), archive))
            )
        })
        .await;
        let elapsed = start.elapsed();
        let stopped = child.kill().await;
        let (_, overlap) = measured.context("resident media run timed out")??;
        stopped?;
        let traffic = proxy.traffic.lock().unwrap().clone();
        ensure!(traffic.gets > 0 && traffic.gets == proxy.count());
        let rows = sqlx::query_as::<_,(i32,Value,Option<f64>)>(
            "SELECT (e.case_metadata->>'ordinal')::int,a.response_evidence,g.aggregate_score
            FROM execution_attempts a JOIN executions e ON (e.run_id,e.run_shard,e.id)=(a.run_id,a.run_shard,a.execution_id)
            JOIN execution_aggregates g ON (g.run_id,g.run_shard,g.attempt_id)=(a.run_id,a.run_shard,a.id)
            WHERE a.run_id=$1 AND a.attempt_no=1 AND e.status='completed' ORDER BY 1",
        )
        .bind(run)
        .fetch_all(db)
        .await?;
        ensure!(rows.len() == CASES, "only {} of {CASES} scored", rows.len());
        let digest = blake3::hash(&data).to_hex().to_string();
        let mut keys = std::collections::BTreeSet::new();
        let mut members = Vec::new();
        for (ordinal, (actual, metadata, score)) in rows.into_iter().enumerate() {
            ensure!(actual == ordinal as i32 && score == Some(1.0));
            ensure!(
                metadata["original_hash"] == digest && metadata["location"]["streamed"] == streamed
            );
            keys.insert(
                metadata["location"]["object"]["key"]
                    .as_str()
                    .context("missing object")?
                    .to_owned(),
            );
            members.push(metadata);
        }
        let puts = keys.len() as u64;
        ensure!(
            puts == if streamed {
                CASES as u64
            } else {
                chunks as u64
            }
        );
        let bytes = (CASES * data.len()) as u64;
        let gets = puts + traffic.gets as u64 + if replay { CASES as u64 } else { 0 };
        let read = bytes + traffic.bytes as u64 + if replay { bytes } else { 0 };
        self.gateway.check(before, puts, bytes, gets, read).await?;
        let status = drive_run_to_status(
            self.cluster,
            name,
            PRIMARY_ALIAS,
            "single-default",
            run,
            "completed",
        )
        .await?;
        ensure!(status["data"]["gate_status"] == "pass");
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM response_uploads WHERE run_id=$1")
                .bind(run)
                .fetch_one(db)
                .await?;
        ensure!(pending == 0);
        println!(
            "media_qualification={}",
            json!({
                "name": name, "cases": CASES, "worker_ms": elapsed.as_millis(),
                "peak_rss_kib": rss, "peak_spool_bytes": disk, "peak_handlers": overlap,
                "put": puts, "get": gets, "input_get": traffic.gets, "written": bytes, "read": read
            })
        );
        Ok((run, members))
    }

    async fn archive(&self, run: Uuid) -> anyhow::Result<String> {
        let tenant = sqlx::query_scalar("SELECT tenant_id FROM runs WHERE id=$1")
            .bind(run)
            .fetch_one(&self.cluster.primary)
            .await?;
        let operator = PlacementClient::new(
            Client::new(Config::new(self.cluster.config.primary_url.clone()))?,
            Default::default(),
        )?;
        let prefix = format!("media-archive-{run}");
        let mut owner: toml::Value = toml::from_str(&self.source)?;
        owner["prefix"] = toml::Value::String(prefix.clone());
        let target = toml::to_string(&owner)?;
        let cancel = CancellationToken::new();
        let mut inventory = None;
        for (version, action) in [
            (1, RunStorageAction::CopyFrom(&self.source)),
            (2, RunStorageAction::Verify),
        ] {
            let req = RunStorageTransfer {
                tenant_id: tenant,
                run_id: run,
                operation_id: Uuid::new_v4(),
                expected_version: version,
                action,
                target_toml: &target,
                page_size: 8,
            };
            let before = self.gateway.sample().await?;
            let start = Instant::now();
            let mut objects = Vec::new();
            let mut complete = false;
            for _ in 0..64 {
                let page = Box::pin(operator.transfer_run_storage(&req, &cancel)).await?;
                objects.extend(page.objects);
                if page.complete {
                    complete = true;
                    break;
                }
            }
            let elapsed = start.elapsed();
            ensure!(complete, "archive inventory exceeded page budget");
            let count = objects.len() as u64;
            let bytes = objects.iter().map(|o| o.byte_count).sum::<u64>();
            let copies = u64::from(version == 1);
            ensure!(count > 0 && operator.run_storage_location(tenant, run).await?.version == 2);
            self.gateway
                .check(
                    before,
                    count * copies,
                    bytes * copies,
                    count * (1 + 2 * copies),
                    bytes * (1 + 2 * copies),
                )
                .await?;
            if let Some(expected) = inventory.as_ref() {
                ensure!(expected == &objects);
            }
            println!(
                "media_archive={}",
                json!({"copy":version==1,"objects":count,"bytes":bytes,"elapsed_ms":elapsed.as_millis()})
            );
            inventory = Some(objects);
        }
        Ok(prefix)
    }
}

pub(super) async fn qualify(
    cluster: &E2eFixture,
    config: &Path,
    directory: &Path,
    id: &str,
) -> anyhow::Result<()> {
    let mut gateway = Gateway { id, gap: 0 };
    let source = fs::read_to_string(std::env::var("VIGILO_STORAGE_CONFIG")?)?;
    let bucket = std::env::var("VIGILO_BLOB_TEST_BUCKET")?;
    let client = hosted::storage_client().await?;
    gateway.calibrate(&client, &bucket).await?;
    let campaign = Campaign {
        cluster,
        config,
        directory,
        gateway,
        source,
    };
    for (name, media, streamed) in [
        ("binary", "application/octet-stream", false),
        ("image", "image/png", true),
        ("video", "video/mp4", true),
    ] {
        let data = Arc::new(fixture(media)?);
        let (run, members) =
            Box::pin(campaign.run(name, media, streamed, data.clone(), None)).await?;
        let prefix = timeout(DEADLINE, Box::pin(campaign.archive(run))).await??;
        // The immutable attempts still identify the original versions.
        // Resolve all physical archive pins in one bounded fixture query.
        let keys = members
            .iter()
            .map(|member| {
                member["location"]["object"]["key"]
                    .as_str()
                    .context("missing packed key")
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let versions = sqlx::query_as::<_, (String, String)>(
            "SELECT v.object_key,v.reference #>> '{revision,id}' FROM run_storage_versions v
             JOIN run_plans p USING(tenant_id,run_id)
             WHERE p.run_id=$1 AND v.binding=p.recovered_binding_hash AND v.object_key=ANY($2)",
        )
        .bind(run)
        .bind(&keys)
        .fetch_all(&cluster.primary)
        .await?
        .into_iter()
        .collect();
        let archive = Arc::new(Archive {
            versions,
            client: client.clone(),
            bucket: bucket.clone(),
            prefix,
            members,
        });
        Box::pin(campaign.run(
            &format!("{name}_replay"),
            media,
            streamed,
            data,
            Some(archive),
        ))
        .await?;
    }
    Ok(())
}
