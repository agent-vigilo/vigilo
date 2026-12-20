//! PostgreSQL owns publication visibility, claim exclusivity and replay.
//! Advance the discovery cutoff directly so no case depends on sleeps.
use serde_json::json;

use super::*;

fn receipt(key: &str, deadline: i64) -> serde_json::Value {
    json!({"key":key,"byte_count":14,"revision":{
        "binding":"a".repeat(64),"mode":"governance","id":"v1","retain_until":deadline}})
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn asset_group_activates_atomically_and_retries_only_unverified_versions(
    pool: PgPool,
) -> Result<()> {
    let upload = Uuid::now_v7();
    let binding = "a".repeat(64);
    let at = now(&pool).await?;
    sqlx::query(
        "INSERT INTO dataset_uploads(tenant_id,id,storage_alias,binding_hash,identity,limits)
         VALUES($1,$1,'cases',$2,'{}','{}')",
    )
    .bind(upload)
    .bind(&binding)
    .execute(&pool)
    .await?;
    let insert = |deadline| {
        sqlx::query("INSERT INTO dataset_upload_objects
        (tenant_id,upload_id,object_key,kind,range_start,range_end,reference,asset_members,acknowledged)
        VALUES($1,$1,'a','assets',0,1,$2,$3,true)")
        .bind(upload).bind(receipt("a",at+7*DAY)).bind(json!([receipt("b",deadline)]))
    };
    assert!(
        insert(at + 60)
            .execute(&pool)
            .await
            .unwrap_err()
            .to_string()
            .contains("insufficient storage retention")
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM storage_retention")
            .fetch_one(&pool)
            .await?,
        0
    );
    insert(at + 7 * DAY).execute(&pool).await?;
    let token = Uuid::now_v7();
    let due = || claim(&pool, &binding, at + 60, token);
    assert!(due().await?.is_empty());
    let publish = || {
        sqlx::query(
            "INSERT INTO dataset_catalog
        (tenant_id,id,storage_alias,binding_hash,dataset_hash,dataset_version_id,limits,manifest)
        VALUES($1,$1,'cases',$2,$2,$1,'{}','{}')",
        )
        .bind(upload)
        .bind(&binding)
    };
    let mut tx = pool.begin().await?;
    publish().execute(&mut *tx).await?;
    assert!(due().await?.is_empty());
    tx.rollback().await?;
    assert!(due().await?.is_empty());
    publish().execute(&pool).await?;
    assert!(claim(&pool, &"b".repeat(64), at, token).await?.is_empty());
    let jobs = due().await?;
    assert_eq!(jobs.len(), 2);
    assert!(due().await?.is_empty());
    checkpoint(&pool, token, &[(jobs[0].id, at + WINDOW)]).await?;
    let successor = Uuid::now_v7();
    let retry = claim(&pool, &binding, at + DAY, successor).await?;
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].id, jobs[1].id);
    assert!(
        checkpoint(&pool, token, &[(jobs[1].id, at + WINDOW)])
            .await
            .is_err()
    );
    checkpoint(&pool, successor, &[(jobs[1].id, at + WINDOW + DAY)]).await?;
    let next = at + 335 * DAY;
    assert!(claim(&pool, &binding, next - 1, token).await?.is_empty());
    let boundary = claim(&pool, &binding, next, token).await?;
    assert_eq!(boundary.len(), 1);
    assert_eq!(boundary[0].id, jobs[0].id);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn overdue_work_is_paged_and_a_crashed_claim_is_recoverable(pool: PgPool) -> Result<()> {
    let at = now(&pool).await?;
    let binding = "c".repeat(64);
    sqlx::query("INSERT INTO storage_retention(source,owner_id,binding,object_key,version_id,byte_count,retain_until,check_at)
        SELECT 'response',gen_random_uuid(),$1,i::text,'v1',12,$2,$3 FROM generate_series(1,65) i")
        .bind(&binding).bind(at-DAY).bind(at-DAY-LEAD).execute(&pool).await?;
    for sql in [
        "DELETE FROM storage_retention",
        "TRUNCATE storage_retention",
        "UPDATE storage_retention SET version_id='other'",
        "UPDATE storage_retention SET retain_until=retain_until-1",
    ] {
        let denied = sqlx::query(sql).execute(&pool).await.unwrap_err();
        assert_eq!(
            denied.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("42501"),
            "{sql}"
        );
    }
    let first = claim(&pool, &binding, at, Uuid::now_v7()).await?;
    assert_eq!(first.len(), 64);
    // A second worker can complete the tail while the full page is stranded.
    // Both sizes have the same database budget, including the recovery pass.
    for (cutoff, expected) in [(at, 1), (at + DAY, 64)] {
        let token = Uuid::now_v7();
        let (result, statements) =
            crate::db::workflows::run_shard_summary::test_support::record_queries(async {
                let jobs = claim(&pool, &binding, cutoff, token).await?;
                assert_eq!(jobs.len(), expected);
                for job in &jobs {
                    assert_eq!(job.retain_until, at - DAY);
                    assert_eq!(first.iter().any(|old| old.id == job.id), cutoff != at);
                }
                let verified = jobs
                    .iter()
                    .map(|job| (job.id, cutoff + WINDOW))
                    .collect::<Vec<_>>();
                checkpoint(&pool, token, &verified).await
            })
            .await;
        result?;
        assert_eq!(statements.len(), 2, "{statements:?}");
    }
    assert!(
        claim(&pool, &binding, at + DAY, Uuid::now_v7())
            .await?
            .is_empty()
    );
    Ok(())
}
