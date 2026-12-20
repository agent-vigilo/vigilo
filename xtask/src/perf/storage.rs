//! Independent object-storage oracle for campaign-owned immutable fixtures.
//!
//! This is outside measured processes and shares no production codec or adapter
//! implementation. It verifies exact bytes and contiguous file membership before
//! accepting samples or seeding synthetic administration fixtures. Reads retain
//! one bounded file, SQL metadata is paged, and teardown owns the entire isolated
//! campaign volume rather than scanning storage prefixes.
use std::{
    path::Path,
    time::Duration,
};

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use aws_sdk_s3::{
    Client,
    config::{
        BehaviorVersion,
        Credentials,
        Region,
        retry::RetryConfig,
        timeout::TimeoutConfig,
    },
    primitives::ByteStream,
};
use postgres::{
    Client as PgClient,
    NoTls,
};
use serde_json::{
    Value,
    json,
};
use tokio::runtime::Runtime;

use super::{
    EXIT_PASS,
    artifact,
    service::ServiceHarness,
};

pub(super) mod distribution;
pub(super) mod retention;

pub(super) const PARALLEL: usize = 4;

/// Fetch independent objects with a fixed concurrency bound and preserve input order.
pub(super) fn parallel(
    count: usize,
    fetch: impl Fn(usize) -> Result<Vec<u8>> + Sync,
) -> Result<Vec<Vec<u8>>> {
    let workers = PARALLEL.min(count);
    let mut output = vec![Vec::new(); count];
    let fetch = &fetch;
    std::thread::scope(|scope| -> Result<()> {
        let jobs = (0..workers)
            .map(|worker| {
                scope.spawn(move || -> Result<Vec<_>> {
                    (worker..count)
                        .step_by(workers)
                        .map(|i| Ok((i, fetch(i)?)))
                        .collect()
                })
            })
            .collect::<Vec<_>>();
        for job in jobs {
            for (i, bytes) in job
                .join()
                .map_err(|_| anyhow::anyhow!("storage transfer worker panicked"))??
            {
                output[i] = bytes;
            }
        }
        Ok(())
    })?;
    Ok(output)
}

/// Own the complete disposable topology until teardown, including on campaign
/// failure. Publish only verified results with a digest of the measured sources.
pub(super) fn asset_campaign(
    name: &str,
    sources: &[&[u8]],
    campaign: impl FnOnce(&mut ServiceHarness) -> Result<Value>,
) -> Result<u8> {
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let id = format!("{name}-{:032x}", rand::random::<u128>());
    let output = artifact::create_run_dir(
        &root,
        Some(Path::new(&format!("target/perf/runs/{id}"))),
        name,
    )?;
    let scratch = tempfile::tempdir_in(&output)?;
    let mut services = ServiceHarness::start(&root, scratch.path(), &id, "good", 256, false)?;
    let result = campaign(&mut services);
    services.stop()?;
    scratch.close()?;
    let mut data = result?;
    let mut hash = blake3::Hasher::new();
    for file in sources {
        hash.update(file);
    }
    for file in [
        include_bytes!("storage.rs").as_slice(),
        include_bytes!("case_storage/ceph.rs"),
        include_bytes!("service.rs"),
    ] {
        hash.update(file);
    }
    data["benchmark_blake3"] = hash.finalize().to_hex().to_string().into();
    let path = output.join(format!("{name}.json"));
    artifact::atomic_json(&path, &data)?;
    println!(
        "{} {}",
        artifact::digest_file(&path)?,
        path.strip_prefix(root)?.display()
    );
    Ok(EXIT_PASS)
}

pub(super) struct Reader {
    runtime: Runtime,
    client: Client,
    prefix: String,
}
impl Reader {
    pub fn new(endpoint: &str, prefix: &str) -> Result<Self> {
        let url = url::Url::parse(endpoint)?;
        ensure!(
            url.scheme() == "http" && url.host_str() == Some("127.0.0.1"),
            "performance storage must be loopback"
        );
        let runtime = Runtime::new()?;
        let client = {
            let _entered = runtime.enter();
            Client::from_conf(
                aws_sdk_s3::config::Builder::new()
                    .behavior_version(BehaviorVersion::latest())
                    .region(Region::new("us-east-1"))
                    .endpoint_url(endpoint)
                    .force_path_style(true)
                    .credentials_provider(Credentials::new(
                        "vigilo_perf",
                        "vigilo_perf_storage_secret",
                        None,
                        None,
                        "performance-fixture",
                    ))
                    .retry_config(RetryConfig::disabled())
                    .timeout_config(
                        TimeoutConfig::builder()
                            .connect_timeout(Duration::from_secs(5))
                            .read_timeout(Duration::from_secs(15))
                            .operation_timeout(Duration::from_secs(120))
                            .build(),
                    )
                    .build(),
            )
        };
        Ok(Self {
            runtime,
            client,
            prefix: prefix.into(),
        })
    }
    /// Proves signed object ownership and exact deletion in the topology tier.
    pub fn probe(&self) -> Result<()> {
        let key = format!("{}/topology-probe/{}", self.prefix, uuid::Uuid::now_v7());
        self.runtime.block_on(async {
            self.client
                .put_object()
                .bucket("vigilo-perf")
                .key(&key)
                .if_none_match("*")
                .body(ByteStream::from_static(b"sentinel"))
                .send()
                .await?;
            let checked = async {
                let object = self
                    .client
                    .get_object()
                    .bucket("vigilo-perf")
                    .key(&key)
                    .send()
                    .await?;
                ensure!(
                    object.body.collect().await?.into_bytes().as_ref() == b"sentinel",
                    "storage topology sentinel changed"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let removed = self
                .client
                .delete_object()
                .bucket("vigilo-perf")
                .key(&key)
                .send()
                .await;
            checked?;
            removed?;
            Ok(())
        })
    }
    /// Verifies the fixture's per-shard gate files independently of production
    /// codecs. Traversal has a fixed bound and rejects cycles, extras and gaps.
    pub fn gate_counts(
        &self,
        control: &str,
        run_id: &str,
        gates: usize,
        cases: usize,
    ) -> Result<()> {
        let mut db = PgClient::connect(control, NoTls)?;
        let reference: Value = db
            .query_one(
                "SELECT manifest FROM run_plans WHERE run_id=$1::text::uuid AND status='ready'",
                &[&run_id],
            )?
            .get(0);
        let manifest: Value = serde_json::from_slice(&self.read(&reference)?)?;
        ensure!(
            manifest["run_id"] == run_id && manifest["schema"] == "vigilo/run-plan-manifest/v1",
            "run manifest identity differs"
        );
        let shards = manifest["shards"]
            .as_array()
            .context("missing plan shards")?;
        ensure!(
            shards.len() == cases.div_ceil(100).min(128),
            "plan shard count differs"
        );
        for (index, shard) in shards.iter().enumerate() {
            ensure!(shard["run_shard"] == index, "shard order differs");
            let expected = (0..cases).filter(|n| n / 100 % 128 == index).count();
            ensure!(
                shard["case_count"] == expected && shard["gate_counts"]["entry_count"] == gates,
                "shard coverage differs"
            );
            let mut next = shard["gate_counts"]["first"].clone();
            let mut found = std::collections::BTreeMap::new();
            let mut pages = 0;
            while !next.is_null() {
                ensure!(pages < 64, "gate chain exceeds fixture bound");
                let page: Value = serde_json::from_slice(&self.read(&next)?)?;
                ensure!(
                    page["schema"] == "vigilo/gate-counts/v1" && page["run_shard"] == index,
                    "gate file identity differs"
                );
                for entry in page["entries"].as_array().context("missing gate entries")? {
                    let id = entry["gate_id"].as_str().context("missing gate ID")?;
                    ensure!(
                        found
                            .insert(id.to_owned(), entry["planned_count"].clone())
                            .is_none(),
                        "duplicate gate count"
                    );
                }
                pages += 1;
                next = page["next"].clone();
            }
            let wanted = (0..gates)
                .map(|n| (format!("gate-{n:02}"), json!(expected)))
                .collect();
            ensure!(
                found == wanted && shard["gate_counts"]["page_count"] == pages,
                "gate membership differs"
            );
        }
        Ok(())
    }

    /// Install a new object under the isolated campaign prefix, refusing
    /// collisions so a repeated write cannot replace previously verified data.
    pub(super) fn put_fixture(&self, key: &str, bytes: Vec<u8>) -> Result<()> {
        self.runtime.block_on(
            self.client
                .put_object()
                .bucket("vigilo-perf")
                .key(format!("{}/{key}", self.prefix))
                .if_none_match("*")
                .body(ByteStream::from(bytes))
                .send(),
        )?;
        Ok(())
    }

    /// Delete one generation-owned key. Callers must validate the entire
    /// durable inventory before issuing the first delete, including on retry.
    pub(super) fn delete_fixture(&self, key: &str) -> Result<()> {
        self.runtime.block_on(
            self.client
                .delete_object()
                .bucket("vigilo-perf")
                .key(format!("{}/{key}", self.prefix))
                .send(),
        )?;
        Ok(())
    }

    /// Independent post-cleanup audit only. Reject truncation and extra keys.
    pub(super) fn fixture_keys(&self, scope: &str) -> Result<std::collections::BTreeSet<String>> {
        let prefix = format!("{}/", self.prefix);
        let result = self.runtime.block_on(
            self.client
                .list_objects_v2()
                .bucket("vigilo-perf")
                .prefix(format!("{prefix}{scope}/"))
                .max_keys(32)
                .send(),
        )?;
        ensure!(
            result.is_truncated() == Some(false),
            "fixture audit exceeds bound"
        );
        result
            .contents()
            .iter()
            .map(|object| {
                Ok(object
                    .key()
                    .and_then(|v| v.strip_prefix(&prefix))
                    .context("invalid audit key")?
                    .to_owned())
            })
            .collect()
    }

    pub(super) fn read(&self, reference: &Value) -> Result<Vec<u8>> {
        ensure!(
            reference["storage_alias"] == "cases" && reference["hash_scheme"] == "blake3-256",
            "unexpected fixture storage reference"
        );
        let key = reference["key"].as_str().context("missing object key")?;
        let count = reference["byte_count"]
            .as_u64()
            .context("missing object byte count")?;
        let bytes = self.get_fixture(key, count)?;
        verify_bytes(reference, &bytes)?;
        Ok(bytes)
    }

    /// Time the bounded transfer separately from the caller's digest and codec checks.
    pub(super) fn get_fixture(&self, key: &str, count: u64) -> Result<Vec<u8>> {
        self.fetch(key, count, None)
    }

    /// A range response must describe the exact slice and original object size.
    /// Reject ignored ranges before collecting any response bytes.
    pub(super) fn get_range(
        &self,
        key: &str,
        total: u64,
        offset: u64,
        count: u64,
    ) -> Result<Vec<u8>> {
        let end = offset.checked_add(count).context("range overflow")?;
        ensure!(
            count > 0 && end <= total && total <= 64 * 1024 * 1024,
            "invalid fixture range"
        );
        self.fetch(key, count, Some((offset, end - 1, total)))
    }

    fn fetch(&self, key: &str, count: u64, range: Option<(u64, u64, u64)>) -> Result<Vec<u8>> {
        ensure!(
            count > 0 && count <= 64 * 1024 * 1024,
            "fixture object exceeds 64 MiB"
        );
        self.runtime.block_on(async {
            let mut request = self
                .client
                .get_object()
                .bucket("vigilo-perf")
                .key(format!("{}/{key}", self.prefix));
            if let Some((start, end, _)) = range {
                request = request.range(format!("bytes={start}-{end}"));
            }
            let mut object = request.send().await?;
            if let Some((start, end, total)) = range {
                verify_range(
                    object.content_range(),
                    object.content_length(),
                    start,
                    end,
                    total,
                )?;
            }
            let mut bytes = Vec::new();
            while let Some(part) = object.body.try_next().await? {
                ensure!(
                    bytes.len() as u64 + part.len() as u64 <= count,
                    "object exceeds advertised size"
                );
                bytes.extend_from_slice(&part);
            }
            ensure!(bytes.len() as u64 == count, "truncated fixture object");
            Ok(bytes)
        })
    }
    /// Iterates the exact acknowledged segment ledger, validating immutable files
    /// and original ordinal order independently of the application reader.
    pub fn segments(
        &self,
        control_url: &str,
        run_id: &str,
        mut accept: impl FnMut(Vec<Value>) -> Result<()>,
    ) -> Result<i64> {
        let mut db = PgClient::connect(control_url, NoTls)?;
        let identity=db.query_one("SELECT r.dataset_id::text,r.expected_execution_count,p.dataset_upload_id::text FROM runs r JOIN run_plans p ON p.run_id=r.id WHERE r.id=$1::text::uuid",&[&run_id])?;
        let dataset: String = identity.get(0);
        let expected: i32 = identity.get(1);
        let upload: String = identity.get(2);
        let mut next = 0_i32;
        let mut after = -1_i32;
        loop {
            let files=db.query("SELECT reference,range_start,range_end FROM dataset_upload_objects WHERE upload_id=$1::text::uuid AND kind='segment' AND acknowledged AND range_start>$2 ORDER BY range_start LIMIT 64",&[&upload,&after])?;
            if files.is_empty() {
                break;
            }
            for file in files {
                let reference: Value = file.get(0);
                let start: i32 = file.get(1);
                let end: i32 = file.get(2);
                ensure!(
                    start == next && end > start,
                    "fixture segment ledger has a gap or overlap"
                );
                let bytes = self.read(&reference)?;
                let records = published_segment(&bytes, &dataset, start, end)?;
                accept(records)?;
                next = end;
                after = start;
            }
        }
        ensure!(
            next == expected,
            "stored fixture has {next} cases, expected {expected}"
        );
        Ok(i64::from(next))
    }
}
fn verify_range(
    header: Option<&str>,
    length: Option<i64>,
    start: u64,
    end: u64,
    total: u64,
) -> Result<()> {
    let expected = format!("bytes {start}-{end}/{total}");
    ensure!(
        header == Some(expected.as_str()) && length == Some((end - start + 1) as i64),
        "unexpected object range or length"
    );
    Ok(())
}

fn verify_bytes(reference: &Value, bytes: &[u8]) -> Result<()> {
    ensure!(
        reference["byte_count"].as_u64() == Some(bytes.len() as u64)
            && reference["digest"].as_str() == Some(blake3::hash(bytes).to_hex().as_str()),
        "fixture object integrity mismatch"
    );
    Ok(())
}
/// Stored pages have local ordinals so the same immutable bytes can move
/// in a new publication. Verify them before applying the ledger offset.
fn published_segment(bytes: &[u8], dataset: &str, start: i32, end: i32) -> Result<Vec<Value>> {
    ensure!(start >= 0 && end > start, "invalid published page interval");
    let mut records = parse_segment(bytes, dataset, 0, end - start)?;
    for (position, record) in (start..end).zip(&mut records) {
        record["case_ordinal"] = position.into();
    }
    Ok(records)
}

pub(super) fn parse_segment(
    bytes: &[u8],
    dataset: &str,
    start: i32,
    end: i32,
) -> Result<Vec<Value>> {
    ensure!(bytes.last() == Some(&b'\n'), "fixture segment is truncated");
    let mut lines = bytes[..bytes.len() - 1].split(|c| *c == b'\n');
    let header: Value = serde_json::from_slice(lines.next().context("missing segment header")?)?;
    ensure!(
        header["schema"] == "vigilo/case-segment/v1"
            && header["dataset_id"] == dataset
            && header["ordinal_start"] == start
            && header["ordinal_end"] == end,
        "fixture segment identity mismatch"
    );
    let mut records = Vec::new();
    for line in lines {
        let record: Value = serde_json::from_slice(line)?;
        ensure!(
            record["case_ordinal"] == start + i32::try_from(records.len())?
                && record["source"].is_object(),
            "fixture case ordinal mismatch"
        );
        let source = &record["source"];
        let mut tags = source["tags"].as_array().cloned().unwrap_or_default();
        tags.sort_by_key(Value::to_string);
        let payload = json!({"task_type":source["task_type"],"case_group":source["case_group"],"input":source["input"],"expected_output":source["expected"],"context":source["context"],"tags":tags,"metadata":source.get("metadata").cloned().unwrap_or_else(||json!({}))});
        ensure!(
            record["case_hash"].as_str()
                == Some(
                    blake3::hash(&serde_json::to_vec(&payload)?)
                        .to_hex()
                        .as_str()
                ),
            "fixture normalized case hash mismatch"
        );
        records.push(record);
    }
    ensure!(
        records.len() == usize::try_from(end - start)?,
        "fixture segment count mismatch"
    );
    Ok(records)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn response_ranges_require_exact_bounds_and_length() {
        let valid = Some("bytes 8-10/20");
        assert!(verify_range(valid, Some(3), 8, 10, 20).is_ok());
        for (header, count) in [
            (None, 20),
            (valid, 2),
            (Some("bytes 7-9/20"), 3),
            (Some("bytes 8-10/21"), 3),
        ] {
            assert!(verify_range(header, Some(count), 8, 10, 20).is_err());
        }
    }

    #[test]
    fn storage_oracle_rejects_corruption_truncation_and_wrong_membership() {
        let bytes = b"sentinel";
        let reference =
            json!({"byte_count":bytes.len(),"digest":blake3::hash(bytes).to_hex().to_string()});
        verify_bytes(&reference, bytes).unwrap();
        assert!(verify_bytes(&reference, b"changed").is_err());
        let dataset = uuid::Uuid::nil().to_string();
        let source = json!({"id":uuid::Uuid::nil(),"task_type":"classification","input":{},"expected":null,"tags":[],"metadata":{}});
        let normalized = json!({"task_type":"classification","case_group":null,"input":{},"expected_output":null,"context":null,"tags":[],"metadata":{}});
        let record = json!({"case_ordinal":0,"case_hash":blake3::hash(&serde_json::to_vec(&normalized).unwrap()).to_hex().to_string(),"source":source});
        let encoded=format!("{}\n{}\n",json!({"schema":"vigilo/case-segment/v1","dataset_id":dataset,"ordinal_start":0,"ordinal_end":1}),record).into_bytes();
        assert_eq!(parse_segment(&encoded, &dataset, 0, 1).unwrap().len(), 1);
        assert_eq!(
            published_segment(&encoded, &dataset, 100, 101).unwrap()[0]["case_ordinal"],
            100
        );
        assert!(published_segment(&encoded, &dataset, 100, 102).is_err());
        let mut misplaced = record.clone();
        misplaced["case_ordinal"] = 100.into();
        let global = format!(
            "{}\n{}\n",
            json!({"schema":"vigilo/case-segment/v1","dataset_id":dataset,"ordinal_start":100,"ordinal_end":101}),
            misplaced
        );
        assert!(published_segment(global.as_bytes(), &dataset, 100, 101).is_err());
        assert!(parse_segment(&encoded[..encoded.len() - 1], &dataset, 0, 1).is_err());
        assert!(parse_segment(&encoded, "other", 0, 1).is_err());
        assert!(parse_segment(&encoded, &dataset, 0, 2).is_err());
    }
}
