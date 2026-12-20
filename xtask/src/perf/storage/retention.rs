//! Measure version-specific Object Lock extensions on disposable Ceph.
//! The harness tears down its own volume and never requests a retention
//! bypass. No external bucket or credentials are accepted.
//! Verify a sentinel before timing, every deadline between passes and all
//! payloads before publishing any samples.

use std::{
    future::Future,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use aws_sdk_s3::{
    Client,
    primitives::{
        ByteStream,
        DateTime,
    },
    types::{
        ObjectLockMode,
        ObjectLockRetention,
        ObjectLockRetentionMode,
    },
};
use serde_json::{
    Value,
    json,
};
use tokio::task::JoinSet;

const COUNT: usize = 30_000;
const BYTES: usize = 2 << 20;
const BUCKET: &str = "retention-fixture";
const DAY: i64 = 86400;

pub(in crate::perf) fn execute() -> Result<u8> {
    ensure!(!cfg!(debug_assertions), "use an optimized harness");
    super::asset_campaign(
        "asset-retention",
        &[
            include_bytes!("retention.rs"),
            include_bytes!("../../../../infra/performance/asset-scale.yml"),
        ],
        |services| {
            let reader = services.storage_reader()?;
            reader.runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(7200), campaign(&reader.client))
                    .await
                    .context("retention workload deadline exceeded")?
            })
        },
    )
}

#[derive(Clone)]
struct Version {
    ordinal: usize,
    id: String,
}

fn payload(ordinal: usize) -> Vec<u8> {
    let mut bytes = vec![0; BYTES];
    blake3::Hasher::new()
        .update(&(ordinal as u64).to_le_bytes())
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

async fn create(client: &Client, ordinal: usize, until: DateTime) -> Result<Version> {
    let response = client
        .put_object()
        .bucket(BUCKET)
        .key(ordinal.to_string())
        .if_none_match("*")
        .object_lock_mode(ObjectLockMode::Governance)
        .object_lock_retain_until_date(until)
        .body(ByteStream::from(payload(ordinal)))
        .send()
        .await?;
    let id = response
        .version_id
        .filter(|id| !id.is_empty() && id != "null")
        .context("missing version")?;
    Ok(Version { ordinal, id })
}

async fn extend(client: &Client, version: &Version, until: DateTime) -> Result<()> {
    client
        .put_object_retention()
        .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32)
        .bucket(BUCKET)
        .key(version.ordinal.to_string())
        .version_id(&version.id)
        .retention(
            ObjectLockRetention::builder()
                .mode(ObjectLockRetentionMode::Governance)
                .retain_until_date(until)
                .build(),
        )
        .send()
        .await?;
    Ok(())
}

async fn verify(client: &Client, version: &Version, until: DateTime) -> Result<()> {
    let head = client
        .head_object()
        .bucket(BUCKET)
        .key(version.ordinal.to_string())
        .version_id(&version.id)
        .send()
        .await?;
    ensure!(
        head.version_id.as_deref() == Some(version.id.as_str())
            && head.object_lock_mode == Some(ObjectLockMode::Governance)
            && head.object_lock_retain_until_date == Some(until)
            && head.content_length == Some(BYTES as i64),
        "version, retention or length mismatch at {}",
        version.ordinal
    );
    Ok(())
}

async fn verify_bytes(client: &Client, version: &Version) -> Result<()> {
    let object = client
        .get_object()
        .bucket(BUCKET)
        .key(version.ordinal.to_string())
        .version_id(&version.id)
        .send()
        .await?;
    ensure!(
        object.version_id.as_deref() == Some(version.id.as_str())
            && object.content_length == Some(BYTES as i64),
        "wrong pinned object"
    );
    let bytes = tokio::time::timeout(Duration::from_secs(120), object.body.collect())
        .await??
        .into_bytes();
    ensure!(
        bytes.as_ref() == payload(version.ordinal),
        "payload changed"
    );
    Ok(())
}

// Keep at most width tasks alive, including completed but uncollected work.
async fn window<T: Send + 'static, F: Future<Output = Result<T>> + Send + 'static>(
    width: usize,
    work: impl Fn(usize) -> F,
) -> Result<Vec<T>> {
    let mut jobs = JoinSet::new();
    let mut results = Vec::with_capacity(COUNT);
    for i in 0..COUNT {
        if jobs.len() == width {
            results.push(jobs.join_next().await.context("missing task")???);
        }
        jobs.spawn(work(i));
    }
    while let Some(result) = jobs.join_next().await {
        results.push(result??);
    }
    ensure!(results.len() == COUNT, "incomplete pass");
    Ok(results)
}

fn stats(mut latency: Vec<Duration>, elapsed: Duration) -> Value {
    latency.sort_unstable();
    let percentile =
        |p: usize| latency[(latency.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.;
    json!({"seconds":elapsed.as_secs_f64(),"requests":latency.len(),
        "requests_per_second":latency.len() as f64 / elapsed.as_secs_f64(),
        "p50_ms":percentile(50),"p95_ms":percentile(95),"p99_ms":percentile(99),"max_ms":percentile(100)})
}

#[derive(Clone, Copy)]
enum Request {
    Extend,
    Verify,
}

async fn measure(
    client: &Client,
    versions: &[Version],
    width: usize,
    until: DateTime,
    request: Request,
) -> Result<Value> {
    let started = Instant::now();
    let latency = window(width, |i| {
        let client = client.clone();
        let version = versions[i].clone();
        async move {
            let start = Instant::now();
            match request {
                Request::Extend => extend(&client, &version, until).await?,
                Request::Verify => verify(&client, &version, until).await?,
            }
            Ok(start.elapsed())
        }
    })
    .await?;
    Ok(stats(latency, started.elapsed()))
}

// A fixed, verified 4 KiB hot range isolates request contention from disk misses.
async fn foreground(
    client: &Client,
    sentinel: &Version,
    stop: &std::sync::atomic::AtomicBool,
    cap: usize,
) -> Result<Value> {
    let expected = payload(sentinel.ordinal);
    let mut latency = Vec::new();
    let started = Instant::now();
    while !stop.load(std::sync::atomic::Ordering::Relaxed) && latency.len() < cap {
        let start = Instant::now();
        let result = client
            .get_object()
            .bucket(BUCKET)
            .key(sentinel.ordinal.to_string())
            .version_id(&sentinel.id)
            .range("bytes=0-4095")
            .send()
            .await?;
        ensure!(
            result.version_id.as_ref() == Some(&sentinel.id) && result.content_length == Some(4096),
            "wrong foreground version or length"
        );
        ensure!(
            result.body.collect().await?.into_bytes()[..] == expected[..4096],
            "bad foreground read"
        );
        latency.push(start.elapsed());
    }
    ensure!(!latency.is_empty(), "missing foreground measurements");
    Ok(stats(latency, started.elapsed()))
}

async fn campaign(client: &Client) -> Result<Value> {
    client
        .create_bucket()
        .bucket(BUCKET)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    let now = chrono::Utc::now().timestamp();
    let deadline = |days: i64| DateTime::from_secs(now + days * DAY);
    let sentinel = create(client, COUNT, deadline(7)).await?;
    verify(client, &sentinel, deadline(7)).await?;
    extend(client, &sentinel, deadline(365)).await?;
    verify(client, &sentinel, deadline(365)).await?;
    let denied = client
        .delete_object()
        .bucket(BUCKET)
        .key(COUNT.to_string())
        .version_id(&sentinel.id)
        .send()
        .await
        .err()
        .context("governance deletion succeeded")?;
    ensure!(
        denied
            .raw_response()
            .is_some_and(|r| r.status().as_u16() == 403),
        "expected deletion denial"
    );
    verify_bytes(client, &sentinel).await?;
    eprintln!("Sentinel verified. Creating {COUNT} protected versions");
    let mut versions = window(8, |i| {
        let client = client.clone();
        let until = deadline(7);
        async move { create(&client, i, until).await }
    })
    .await?;
    versions.sort_by_key(|v| v.ordinal);
    ensure!(
        versions.iter().enumerate().all(|(i, v)| v.ordinal == i),
        "wrong version inventory"
    );
    measure(client, &versions, 8, deadline(7), Request::Verify).await?;
    eprintln!("All initial seven-day deadlines verified");
    let baseline = foreground(client, &sentinel, &false.into(), 2000).await?;
    let mut samples = Vec::new();
    // Reverse the sequence to expose order effects. Every pass must move
    // the deadline forward, including simulated renewals 30 days before expiry.
    for (pass, width) in [1, 4, 8, 8, 4, 1].into_iter().enumerate() {
        let days = 365 + 335 * pass as i64;
        let stop = std::sync::atomic::AtomicBool::new(false);
        let renewal = async {
            let update = measure(client, &versions, width, deadline(days), Request::Extend).await?;
            let audit = measure(client, &versions, width, deadline(days), Request::Verify).await?;
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok::<_, anyhow::Error>((update, audit))
        };
        let ((update, audit), reads) =
            tokio::try_join!(renewal, foreground(client, &sentinel, &stop, 500_000))?;
        eprintln!(
            "Verified {COUNT} at concurrency {width}: PUT {} s, HEAD {} s",
            update["seconds"], audit["seconds"]
        );
        samples
            .push(json!({"foreground":reads,"concurrency":width,"deadline_days":days,"update":update,"audit":audit}));
    }
    window(8, |i| {
        let client = client.clone();
        let version = versions[i].clone();
        async move { verify_bytes(&client, &version).await }
    })
    .await?;
    Ok(
        json!({"schema":"asset-retention/v1","objects":COUNT,"bytes_per_object":BYTES,
        "foreground_baseline":baseline,"mode":"governance","initial_days":7,"samples":samples}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn uses_nearest_rank_and_wall_time_for_throughput() {
        let times = (1..=100).rev().map(Duration::from_millis).collect();
        let result = stats(times, Duration::from_secs(5));
        assert_eq!(result["p50_ms"], 50.);
        assert_eq!(result["p95_ms"], 95.);
        assert_eq!(result["p99_ms"], 99.);
        assert_eq!(result["requests_per_second"], 20.);
    }
}
