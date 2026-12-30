//! Compare database work for identical cases under different execution boundaries.
//! SQLx owns the database. Plans enter at dispatch so alternate widths never
//! bypass the fixed-size assumptions of the production planner or case reader.

use std::time::{
    Duration,
    Instant,
};

use super::*;
use crate::{
    context::database::ExecutionWriteRoute,
    db::workflows::{
        chunk_processing,
        local_shard_admission::LocalShardRouteHint,
        run_dispatch::postgres_tests as fixture,
    },
    models::run_chunk::run_shard_for_chunk_index,
};

#[path = "chunk_cost/concurrent.rs"]
mod concurrent;

const CASES: i32 = 1100;
const LEASE: i32 = 120;

#[derive(Default, serde::Serialize)]
struct Sample {
    dispatch_us: u64,
    chunks: usize,
    cases: usize,
    reads: usize,
    bytes: usize,
    read_us: u64,
    lease_us: u64,
    allocation_us: u64,
    heartbeat_us: u64,
    results_us: u64,
    settlement_us: u64,
}

fn elapsed(start: Instant) -> u64 {
    start.elapsed().as_micros().try_into().unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn chunk_lifecycle_cost(pool: PgPool) {
    let db = fixture::dispatch_pool(&pool, 1).await;
    let mut shapes = [
        ("fixed", vec![100; 11]),
        ("split", [vec![50, 99, 51], vec![100; 9]].concat()),
        ("tails", [100, 10].repeat(10)),
        ("segments", [100, 8, 1, 1].repeat(10)),
        ("uniform50", vec![50; 22]),
        ("uniform25", vec![25; 44]),
        ("uniform10", vec![10; 110]),
    ];
    let rounds = match std::env::var("VIGILO_CHUNK_BENCHMARK") {
        Err(std::env::VarError::NotPresent) => 0,
        Ok(value) if value == "1" => shapes.len(),
        _ => panic!("VIGILO_CHUNK_BENCHMARK must be 1 or unset"),
    };
    let mut samples = Vec::new();
    for round in 0..=rounds {
        for (name, widths) in &shapes {
            // The regular PostgreSQL tier exercises short, uneven ranges only.
            if rounds == 0 && *name != "split" {
                continue;
            }
            let sample = tokio::time::timeout(Duration::from_secs(60), measure(&db, widths))
                .await
                .unwrap();
            if round > 0 {
                samples.push(json!({"round":round,"shape":name,"widths":widths,"timing":sample}));
            }
        }
        shapes.rotate_left(1);
    }
    db.close().await;
    if rounds > 0 {
        println!("\nCHUNK_COST {}", serde_json::to_string(&samples).unwrap());
    }
}

async fn measure(db: &PgPool, widths: &[i32]) -> Sample {
    assert_eq!(widths.iter().sum::<i32>(), CASES);
    let mut sample = Sample::default();
    let (run, jobs) = dispatch(db, widths, &mut sample).await;
    let worker_id = Uuid::now_v7();
    for job in &jobs {
        process(db, *job, worker_id, &mut sample, None).await;
    }
    check(db, run, &jobs, None).await;
    sample
}

#[derive(Clone, Copy)]
struct Job {
    run: Uuid,
    id: Uuid,
    shard: i16,
    offset: i32,
    width: i32,
}

async fn dispatch(db: &PgPool, widths: &[i32], sample: &mut Sample) -> (Uuid, Vec<Job>) {
    assert!(
        !widths.is_empty()
            && run_shard_for_chunk_index(widths.len() - 1) as usize == widths.len() - 1
    );
    assert!(widths.iter().all(|w| (1..=100).contains(w)));
    let shards: Vec<_> = (0..widths.len())
        .map(|i| (run_shard_for_chunk_index(i), 1))
        .collect();
    let run = fixture::seed_chunk_ranges(db, &shards, widths).await;
    crate::db::test_support::rewrite_fixture(db,"runs",sqlx::query("UPDATE runs SET config_snapshot = '{\"run_plan\":{\"digest\":\"accepted-root\"}}' WHERE id=$1")
        .bind(run)).await.unwrap();
    let router = fixture::fixed_dispatch_router(db, 1);
    let start = Instant::now();
    for _ in widths {
        let claim = run_dispatch::claim_next_dispatch_route(db, &[])
            .await
            .unwrap()
            .unwrap();
        let window = fixture::dispatch_colocated_claim(&router, claim, None)
            .await
            .unwrap();
        assert_eq!(window.id, run);
        assert_eq!(window.chunks_marked_dispatched, 1);
        assert_eq!(window.chunk_ready_event_records_inserted, 1);
        assert!(!window.has_remaining_chunks);
    }
    sample.dispatch_us = elapsed(start);
    assert_eq!(
        fixture::chunk_ready_event_count(db, run).await,
        widths.len() as i64
    );
    let ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM run_chunks WHERE run_id=$1 ORDER BY ordinal_start")
            .bind(run)
            .fetch_all(db)
            .await
            .unwrap();
    assert_eq!(ids.len(), widths.len());
    let mut offset = 0;
    let jobs = ids
        .into_iter()
        .zip(widths)
        .enumerate()
        .map(|(i, (id, &width))| {
            let job = Job {
                run,
                id,
                shard: shards[i].0,
                offset,
                width,
            };
            offset += width;
            job
        })
        .collect();
    (run, jobs)
}

async fn check(db: &PgPool, run: Uuid, jobs: &[Job], ids: Option<&[Uuid]>) {
    let mut expected = Vec::new();
    for job in jobs {
        for i in job.offset..job.offset + job.width {
            let id = ids.map_or_else(|| Uuid::from_u128(i as u128 + 1), |ids| ids[i as usize]);
            expected.push((id, job.id));
        }
    }
    expected.sort_unstable();
    verify(db, run, &expected, jobs.len()).await;
}

async fn process(
    db: &PgPool,
    job: Job,
    worker_id: Uuid,
    sample: &mut Sample,
    source: Option<&concurrent::Source>,
) {
    let Job {
        run,
        id,
        shard,
        offset,
        width,
    } = job;
    let router = fixture::fixed_dispatch_router(db, 1);
    let profile = run_profile(vec![case_group(
        "default",
        "classification",
        if source.is_some() {
            vec![]
        } else {
            vec!["sentiment"]
        },
        "test/evaluator:1.0.0",
        AggregationMethod::WeightedMean,
    )]);
    let route = ExecutionWriteRoute {
        pool: db.clone(),
        hint: LocalShardRouteHint {
            run_id: run,
            run_shard: shard,
            database_alias: "primary".into(),
            write_epoch: 1,
        },
    };
    let identity = chunk_processing::AcceptedWork {
        tenant_id: Uuid::nil(),
        plan_digest: "accepted-root",
    };
    let start = Instant::now();
    let chunk = chunk_processing::claim_hinted_chunk_for_processing(
        &router,
        &route,
        id,
        LEASE,
        Some(&identity),
    )
    .await
    .unwrap()
    .unwrap();
    let chunk = chunk_processing::extend_chunk_lease(db, &chunk, LEASE)
        .await
        .unwrap()
        .unwrap();
    sample.lease_us += elapsed(start);
    assert_eq!(
        (chunk.ordinal_start, chunk.ordinal_end),
        (offset, offset + width)
    );
    let cases: Vec<_> = if let Some(source) = source {
        let start = Instant::now();
        let cases = source.read(job, sample).await.unwrap();
        sample.read_us += elapsed(start);
        cases
    } else {
        (offset..offset + width)
            .map(|n| {
                let mut case = worker_case(None);
                case.case_ordinal = n;
                case.case_id = Uuid::from_u128(n as u128 + 1);
                case
            })
            .collect()
    };
    sample.chunks += 1;
    sample.cases += cases.len();
    let plans: Vec<_> = cases
        .iter()
        .map(|case| evaluation_plan_for_case(&profile, case).unwrap())
        .collect();
    let lease = AttemptLeaseContext {
        worker_id,
        worker_host: None,
        queue_message_id: Uuid::now_v7(),
        broker_message_id: None,
        lease_seconds: LEASE,
    };
    let start = Instant::now();
    let allocations = allocate_execution_attempts_for_cases(
        db,
        &chunk,
        &lease,
        &profile,
        &fixture_catalog(),
        &cases,
        &plans,
    )
    .await
    .unwrap();
    sample.allocation_us += elapsed(start);
    assert_eq!(allocations.len(), cases.len());
    let start = Instant::now();
    let (chunk, renewed) =
        super::super::renew_chunk_and_attempt_leases(db, &chunk, worker_id, LEASE, LEASE)
            .await
            .unwrap()
            .unwrap();
    sample.heartbeat_us += elapsed(start);
    assert_eq!(renewed, width as u64);
    let mut transitions = Vec::new();
    let mut results = Vec::new();
    for a in allocations {
        assert!(a.should_process && a.attempt_no == 1);
        let attempt_id = a.attempt_id.unwrap();
        results.push(CompletedExecutionPersistence {
            execution_id: a.execution_id,
            attempt_id,
            attempt_no: 1,
            result_rows: Vec::new(),
            overall_status: "passed".into(),
            aggregate_score: Some(1.0),
            evaluator_result_count: 0,
            dimension_scores: json!({}),
            blocking_failures: json!([]),
            summary: json!({}),
        });
        transitions.push(ExecutionTerminalTransition {
            http_policy_revisions: Default::default(),
            execution_id: a.execution_id,
            attempt_id,
            attempt_no: 1,
            completed: true,
            error_message: None,
            requires_worker_lease: true,
            agent_invocation: None,
            agent_failure: None,
            response_evidence: None,
        });
    }
    let case_ids: Vec<_> = cases.iter().map(|c| c.case_id).collect();
    let start = Instant::now();
    persist_completed_execution_results_batch(db, &chunk, worker_id, &results)
        .await
        .unwrap();
    sample.results_us += elapsed(start);
    let start = Instant::now();
    finalize_execution_terminal_transitions(
        db,
        chunk.tenant_id,
        run,
        shard,
        worker_id,
        1,
        &transitions,
    )
    .await
    .unwrap();
    let state =
        super::super::summarize_chunk_execution_state(db, chunk.tenant_id, run, shard, &case_ids)
            .await
            .unwrap();
    assert_eq!(state.open_execution_count, 0);
    assert_eq!(
        chunk_processing::mark_chunk_completed_and_settle(db, &chunk)
            .await
            .unwrap(),
        1
    );
    sample.settlement_us += elapsed(start);
}

async fn verify(db: &PgPool, run: Uuid, expected: &[(Uuid, Uuid)], chunks: usize) {
    let actual:Vec<(Uuid,Uuid)> = sqlx::query_as(
        "SELECT e.case_id,e.chunk_id FROM executions e
         JOIN execution_attempts a ON (e.run_id,e.run_shard,e.id)=(a.run_id,a.run_shard,a.execution_id)
         JOIN execution_aggregates g ON (a.run_id,a.run_shard,a.execution_id)=(g.run_id,g.run_shard,g.execution_id)
         WHERE e.run_id=$1 AND e.status='completed' AND a.status='completed'
           AND a.id=e.current_attempt_id AND a.attempt_no=1 AND g.overall_status='passed'
         ORDER BY e.case_id")
        .bind(run).fetch_all(db).await.unwrap();
    assert_eq!(actual, expected);
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM executions WHERE run_id=$1),
                (SELECT count(*) FROM execution_attempts WHERE run_id=$1),
                (SELECT count(*) FROM execution_aggregates WHERE run_id=$1)",
    )
    .bind(run)
    .fetch_one(db)
    .await
    .unwrap();
    let n = expected.len() as i64;
    assert_eq!(counts, (n, n, n));
    let settled: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM run_chunk_settlements s
         JOIN run_chunks c ON (c.run_id,c.run_shard,c.id)=(s.run_id,s.run_shard,s.chunk_id)
         JOIN run_shard_dispatch_cursors d ON (d.run_id,d.run_shard)=(s.run_id,s.run_shard)
         WHERE c.run_id=$1 AND c.status='completed' AND c.lease_token IS NULL
           AND d.status='drained' AND s.disposition='completed'
           AND (s.ordinal_start,s.ordinal_end)=(c.ordinal_start,c.ordinal_end)
           AND (s.summary->>'passed_execution_count')::int=c.ordinal_end-c.ordinal_start",
    )
    .bind(run)
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(settled, chunks as i64);
}
