//! Hold a writer between pinning and publication. A second transaction sees
//! exactly the state it would see while the first upload is still in flight.
use super::*;
use crate::db::workflows::run_plan::postgres_tests::staging_lease;

async fn acquire(db: &PgPool, lease: Lease, digests: &[&str]) -> Vec<Generation> {
    let inputs = digests.iter().map(|d| (*d, (Uuid::now_v7(), 42))).collect();
    let mut rows = pin(db, lease, &"2".repeat(64), "cases", &inputs)
        .await
        .unwrap();
    rows.sort_by(|a, b| a.digest.cmp(&b.digest));
    rows
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn simultaneous_plans_share_one_writer_without_blocking_unrelated_digests(db: PgPool) {
    let first = staging_lease(&db).await;
    let second = staging_lease(&db).await;
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    let owner = acquire(&db, first, &[&a]).await;
    let follower = acquire(&db, second, &[&a, &b]).await;
    assert_eq!(owner[0].state, "staging");
    assert_eq!(follower[1].state, "staging");
    assert_eq!(owner[0].id, follower[0].id);
    assert_eq!(
        follower[0].state, "waiting",
        "second run would upload the same key"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn expired_writer_cannot_share_a_key_with_its_replacement(db: PgPool) {
    let first = staging_lease(&db).await;
    let second = staging_lease(&db).await;
    let a = "a".repeat(64);
    let old = acquire(&db, first, &[&a]).await.remove(0);
    sqlx::query("UPDATE cell_evaluator_artifacts SET write_until=clock_timestamp()-interval '1 second' WHERE id=$1")
        .bind(old.id).execute(&db).await.unwrap();
    let next = acquire(&db, second, &[&a]).await.remove(0);
    assert_eq!(next.state, "staging");
    assert_ne!(
        next.id, old.id,
        "late PUT could create another version on the replacement key"
    );
    let retired: bool = sqlx::query_scalar("SELECT state='evicting' AND idle_after IS NOT NULL FROM cell_evaluator_artifacts WHERE id=$1")
        .bind(old.id).fetch_one(&db).await.unwrap();
    assert!(retired);
    assert!(publish(&db, first, vec![receipt(old.id)]).await.is_err());
    publish(&db, second, vec![receipt(next.id)]).await.unwrap();
    let restored = acquire(&db, first, &[&a]).await.remove(0);
    assert_eq!((restored.id, restored.state.as_str()), (next.id, "ready"));
}

fn receipt(id: Uuid) -> serde_json::Value {
    serde_json::json!({"id":id,"revision":{
        "id":format!("version-{id}"),"binding":"2".repeat(64),"mode":"governance",
        "retain_until":chrono::Utc::now().timestamp()+7*86400
    }})
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn only_the_writer_can_publish_and_followers_pin_the_exact_version(db: PgPool) {
    let first = staging_lease(&db).await;
    let second = staging_lease(&db).await;
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    let writer = acquire(&db, first, &[&a, &b]).await;
    let ids: Vec<_> = writer.iter().map(|g| g.id).collect();
    let follower = acquire(&db, second, &[&a, &b]).await;
    assert!(follower.iter().all(|g| g.state == "waiting"));
    assert!(publish(&db, second, vec![receipt(ids[0])]).await.is_err());
    // Partially matched acknowledgements must roll back the whole batch.
    assert!(
        publish(&db, first, vec![receipt(ids[0]), receipt(Uuid::now_v7())])
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM cell_evaluator_pins")
            .fetch_one(&db)
            .await
            .unwrap(),
        0
    );
    publish(&db, first, ids.iter().copied().map(receipt).collect())
        .await
        .unwrap();
    wait_for_writers(&db, second, &ids).await.unwrap();
    let ready = acquire(&db, second, &[&a, &b]).await;
    for (g, id) in ready.iter().zip(ids) {
        assert_eq!(g.id, id);
        assert_eq!(g.state, "ready");
        assert_eq!(g.revision.as_ref().unwrap().id, format!("version-{id}"));
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM cell_evaluator_pins")
            .fetch_one(&db)
            .await
            .unwrap(),
        4
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM storage_retention WHERE source='artifact'"
        )
        .fetch_one(&db)
        .await
        .unwrap(),
        2
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn releasing_a_failed_plan_retires_only_its_unfinished_writes(db: PgPool) {
    let first = staging_lease(&db).await;
    let second = staging_lease(&db).await;
    let a = "a".repeat(64);
    let b = "b".repeat(64);
    let old = acquire(&db, first, &[&a]).await.remove(0);
    let other = acquire(&db, second, &[&b]).await.remove(0);
    abandon(&db, first).await.unwrap();
    run_plan::release(&db, first, Some("interrupted after PUT"))
        .await
        .unwrap();
    let replacement = acquire(&db, second, &[&a]).await.remove(0);
    assert_eq!(replacement.state, "staging");
    assert_ne!(replacement.id, old.id);
    assert!(publish(&db, first, vec![receipt(old.id)]).await.is_err());
    assert!(abandon(&db, first).await.is_err());
    publish(
        &db,
        second,
        vec![receipt(other.id), receipt(replacement.id)],
    )
    .await
    .unwrap();
    let retired:bool=sqlx::query_scalar("SELECT state='evicting' AND idle_after>clock_timestamp() AND NOT EXISTS (SELECT FROM cell_evaluator_pins WHERE artifact_id=$1) FROM cell_evaluator_artifacts WHERE id=$1").bind(old.id).fetch_one(&db).await.unwrap();
    assert!(retired);
}
