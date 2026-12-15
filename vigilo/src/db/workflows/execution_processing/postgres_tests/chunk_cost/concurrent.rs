//! Exercise competing consumers of one dispatched run in an isolated SQLx database.
//! A bounded fixture supplied by the performance harness substitutes immutable
//! segment locations for the fixed-width planner. Workers share no object cache.

use std::{
    collections::HashSet,
    path::Path,
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
};

use anyhow::ensure;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    blob_storage::{
        BlobStorage,
        Budget,
        config::OwnerConfig,
    },
    contracts::case_storage::{
        FormatLimits,
        ObjectRef,
        decode_case_segment,
    },
};

#[derive(Deserialize)]
struct Segment {
    start: i32,
    end: i32,
    object: ObjectRef,
}

#[derive(Deserialize)]
struct Publication {
    name: String,
    dataset: Uuid,
    ids: Vec<Uuid>,
    segments: Vec<Segment>,
    fixed: Vec<i32>,
    packed: Vec<i32>,
}

impl Publication {
    fn validate(&self) -> anyhow::Result<()> {
        let n = self.ids.len();
        ensure!(
            (1..=10100).contains(&n) && self.ids.iter().collect::<HashSet<_>>().len() == n,
            "invalid case identities"
        );
        for widths in [&self.fixed, &self.packed] {
            ensure!(
                widths.len() <= 128
                    && widths.iter().all(|w| (1..=100).contains(w))
                    && widths.iter().sum::<i32>() == n as i32,
                "invalid chunk coverage"
            );
        }
        let mut next = 0;
        for s in &self.segments {
            ensure!(
                s.start == next && s.end > next && s.end <= next + 100,
                "invalid segment range"
            );
            next = s.end;
        }
        ensure!(next == n as i32, "incomplete publication");
        Ok(())
    }
}

pub(super) struct Source {
    publication: Arc<Publication>,
    store: Box<dyn BlobStorage>,
}

impl Source {
    pub(super) async fn read(
        &self,
        job: Job,
        sample: &mut Sample,
    ) -> anyhow::Result<Vec<chunk_processing::WorkerCaseBatchItem>> {
        let limits = FormatLimits::default();
        let cancel = CancellationToken::new();
        let p = &self.publication;
        let mut cases = Vec::with_capacity(job.width as usize);
        let end = job.offset + job.width;
        let first = p.segments.partition_point(|s| s.end <= job.offset);
        for s in p.segments[first..].iter().take_while(|s| s.start < end) {
            let bytes = crate::dataset_ingestion::read_bytes(
                self.store.as_ref(),
                &s.object,
                Budget::standard(),
                &cancel,
            )
            .await?;
            sample.reads += 1;
            sample.bytes += bytes.len();
            let verified = s.object.verify(&bytes, &limits)?;
            let records = decode_case_segment(&verified)?.validate(&limits)?;
            let h = records.header();
            ensure!(
                h.dataset_id == p.dataset
                    && h.ordinal_start == 0
                    && h.ordinal_end == s.end - s.start,
                "wrong segment header"
            );
            for record in records {
                let mut record = record?;
                record.case_ordinal += s.start;
                let i = record.case_ordinal;
                if (job.offset..end).contains(&i) {
                    let case = record.validate()?;
                    ensure!(
                        i == job.offset + cases.len() as i32 && case.id == p.ids[i as usize],
                        "incorrect execution input"
                    );
                    cases.push(crate::case_reader::worker_case(record, case)?);
                }
            }
        }
        ensure!(cases.len() == job.width as usize, "incomplete worker range");
        Ok(cases)
    }
}

#[derive(Clone)]
struct Worker {
    db: PgPool,
    source: Option<Arc<Source>>,
}

/// Reserve one job per worker, then pull remaining jobs in dispatch order.
/// Pool creation, run seeding and receipt validation are outside the timers.
async fn trial(db: &PgPool, workers: &[Worker], widths: &[i32]) -> serde_json::Value {
    let mut scheduling = Sample::default();
    let (run, jobs) = dispatch(db, widths, &mut scheduling).await;
    let jobs = Arc::new(jobs);
    let next = Arc::new(AtomicUsize::new(workers.len()));
    let gate = Arc::new(tokio::sync::Barrier::new(workers.len() + 1));
    let mut tasks = tokio::task::JoinSet::new();
    for (i, worker) in workers.iter().enumerate() {
        let worker = worker.clone();
        let (jobs, next, gate) = (jobs.clone(), next.clone(), gate.clone());
        tasks.spawn(async move {
            let mut sample = Sample::default();
            let id = Uuid::now_v7();
            let mut index = i;
            gate.wait().await;
            while let Some(&job) = jobs.get(index) {
                process(&worker.db, job, id, &mut sample, worker.source.as_deref()).await;
                index = next.fetch_add(1, Ordering::Relaxed);
            }
            sample
        });
    }
    let start = Instant::now();
    gate.wait().await;
    let mut samples = Vec::new();
    while let Some(result) = tasks.join_next().await {
        samples.push(result.unwrap());
    }
    let wall = elapsed(start);
    assert_eq!(
        samples.iter().map(|s| s.chunks).sum::<usize>(),
        widths.len()
    );
    assert!(samples.iter().all(|s| s.chunks > 0));
    check(
        db,
        run,
        &jobs,
        workers[0]
            .source
            .as_ref()
            .map(|s| s.publication.ids.as_slice()),
    )
    .await;
    json!({"dispatch_us":scheduling.dispatch_us,"worker_wall_us":wall,"total_us":wall+scheduling.dispatch_us,"per_worker":samples})
}

async fn campaign(pool: PgPool, publications: Vec<Publication>, config: OwnerConfig) {
    let mut results = Vec::new();
    for p in publications {
        p.validate().unwrap();
        let p = Arc::new(p);
        let mut workers = Vec::new();
        for _ in 0..4 {
            let store = config
                .reader(
                    FormatLimits::default(),
                    Budget::standard(),
                    &CancellationToken::new(),
                )
                .await
                .unwrap();
            workers.push(Worker {
                db: fixture::dispatch_pool(&pool, 1).await,
                source: Some(Arc::new(Source {
                    publication: p.clone(),
                    store,
                })),
            });
        }
        for (round, counts) in [[4].as_slice(), &[1, 2, 4], &[4, 2, 1]]
            .into_iter()
            .enumerate()
        {
            for &count in counts {
                let mut plans = [("fixed", &p.fixed), ("packed", &p.packed)];
                if round == 2 {
                    plans.reverse();
                }
                for (policy, widths) in plans {
                    let sample = tokio::time::timeout(
                        Duration::from_secs(180),
                        trial(&pool, &workers[..count], widths),
                    )
                    .await
                    .unwrap();
                    results.push(json!({"name":p.name,"round":round,"workers":count,"policy":policy,"sample":sample}));
                }
            }
        }
        for worker in workers {
            worker.db.close().await;
        }
    }
    pool.close().await;
    println!("\nWORKER_COST {}", serde_json::to_string(&results).unwrap());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_chunk_lifecycle(pool: PgPool) {
    let Some(path) = std::env::var_os("VIGILO_CHUNK_FIXTURE") else {
        let workers = [
            Worker {
                db: fixture::dispatch_pool(&pool, 1).await,
                source: None,
            },
            Worker {
                db: fixture::dispatch_pool(&pool, 1).await,
                source: None,
            },
        ];
        tokio::time::timeout(
            Duration::from_secs(60),
            trial(&pool, &workers, &[50, 99, 51, 100]),
        )
        .await
        .unwrap();
        for worker in workers {
            worker.db.close().await;
        }
        return;
    };
    let path = Path::new(&path);
    assert!(path.is_file() && path.metadata().unwrap().len() <= 4 * 1024 * 1024);
    let publications: Vec<Publication> =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(publications.len(), 3);
    let config = OwnerConfig::load(Path::new(
        &std::env::var_os("VIGILO_STORAGE_CONFIG").unwrap(),
    ))
    .unwrap();
    let options = pool.connect_options().as_ref().clone();
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let db = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect_with(options)
                    .await
                    .unwrap();
                campaign(db, publications, config).await;
            });
    })
    .await
    .unwrap();
}
