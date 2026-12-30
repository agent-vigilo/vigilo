//! Exercise registry constraints on the actual tables, including direct SQL
//! writers, deferred catalog insertion, and overlapping publication transactions.
//! Only the retained metadata is synthetic. No signing or storage is simulated here.
use sqlx::{
    Postgres,
    Transaction,
};

use super::*;
use crate::db::test_support::wait_for_blocked_transaction;

// Mixed ASCII prevents compression from hiding a too-wide index tuple.
pub(super) fn mixed(len: usize) -> String {
    let mut bytes = vec![0; len];
    blake3::Hasher::new()
        .update(b"registry name fixture")
        .finalize_xof()
        .fill(&mut bytes);
    bytes
        .into_iter()
        .map(|b| {
            b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-"[usize::from(b) % 63]
                as char
        })
        .collect()
}

async fn catalog(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    ns: &str,
    name: &str,
    version: &str,
) -> sqlx::Result<()> {
    sqlx::query("INSERT INTO evaluators(id,namespace,name,version,content_hash,wasm_size_bytes,
        interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,runtime,runtime_version,runtime_fingerprint)
        VALUES($1,$2,$3,$4,$5,1,'fixture','1','world','hash','adapter','wasmtime','test','test')")
        .bind(id).bind(ns).bind(name).bind(version).bind(blake3::hash(id.as_bytes()).to_hex().to_string())
        .execute(&mut **tx).await?;
    Ok(())
}

async fn release(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    ns: &str,
    name: &str,
    version: &str,
    key: &str,
) -> sqlx::Result<bool> {
    sqlx::query("INSERT INTO evaluator_package_claims(attempt_id,published) VALUES($1,true)")
        .bind(id)
        .execute(&mut **tx)
        .await?;
    let digest = blake3::hash(id.as_bytes()).to_hex().to_string();
    let descriptor = json!({
        "archive":{"blake3":digest},
        "publication_evidence":{
            "kind":"publisher", "key_id":key, "payload":"Zml4dHVyZQ==", "signature":"cHJvb2Y="
        }
    });
    let n = sqlx::query(
        "INSERT INTO evaluator_package_releases
        (namespace,name,version,attempt_id,descriptor,publisher_key_id,publication_id)
        VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",
    )
    .bind(ns)
    .bind(name)
    .bind(version)
    .bind(id)
    .bind(descriptor)
    .bind(key)
    .bind(format!("v1:{digest}"))
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(n == 1)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn maximum_references_fit_catalog_release_and_owner_keys(pool: PgPool) -> anyhow::Result<()> {
    let signer = publisher_fixture::Signer::register(&pool, "x").await?;
    let base = signed_release(&pool, "x", "0.1.0", signer.key_id(), 1).await;
    assert_eq!(operator(&pool, "x").inspect(&base).await?.name, "score");
    let mut failures = Vec::new();
    for (shape, name, v) in [
        ("name", mixed(4088), "1.0.0".to_owned()),
        ("version", "a".to_owned(), format!("1.0.0+{}", mixed(4086))),
    ] {
        let text = format!("x/{name}:{v}");
        assert_eq!(text.len(), 4096);
        let reference = EvaluatorId::parse(&text)?;
        let before = failures.len();
        for table in ["catalog", "release", "owner"] {
            let mut tx = pool.begin().await?;
            let id = Uuid::now_v7();
            let result = match table {
                "catalog" => catalog(&mut tx, id, "x", &name, &v).await,
                "release" => release(&mut tx, id, "x", &name, &v, signer.key_id())
                    .await
                    .map(|inserted| assert!(inserted)),
                // Probe the owner index independently even when release insertion fails.
                _ => sqlx::query(
                    "INSERT INTO evaluator_publisher_versions
                       (owner_id,name,version,publication_id,key_id,archive_blake3,first_attempt_id)
                     SELECT owner_id,$1,$2,publication_id,key_id,archive_blake3,first_attempt_id
                     FROM evaluator_publisher_versions WHERE name='score'",
                )
                .bind(&name)
                .bind(&v)
                .execute(&mut *tx)
                .await
                .map(|r| assert_eq!(r.rows_affected(), 1)),
            };
            tx.rollback().await?;
            if let Err(error) = result {
                failures.push(format!("{shape} {table}: {error}"));
            }
        }
        if failures.len() == before {
            let mut tx = pool.begin().await?;
            let id = Uuid::now_v7();
            assert!(release(&mut tx, id, "x", &name, &v, signer.key_id()).await?);
            catalog(&mut tx, id, "x", &name, &v).await?;
            tx.commit().await?;
            assert_eq!(operator(&pool, "x").inspect(&reference).await?.id, id);
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn direct_writes_reject_ambiguous_and_overlong_keys(pool: PgPool) -> anyhow::Result<()> {
    let signer = publisher_fixture::Signer::register(&pool, "x").await?;
    let long = "n".repeat(4089);
    let mut accepted = vec![];
    for (shape, name, v) in [
        ("slash", "a/b", "1.0.0"),
        ("colon", "a:b", "1.0.0"),
        ("suffix", "a", "1.0.0@pin"),
        ("4097", &long, "1.0.0"),
    ] {
        for table in ["catalog", "release"] {
            let mut tx = pool.begin().await?;
            let id = Uuid::now_v7();
            let result = if table == "catalog" {
                catalog(&mut tx, id, "x", name, v).await
            } else {
                release(&mut tx, id, "x", name, v, signer.key_id())
                    .await
                    .map(|inserted| assert!(inserted))
            };
            tx.rollback().await?;
            match result {
                Ok(()) => accepted.push((table, shape)),
                Err(e) => assert_eq!(
                    e.as_database_error().and_then(|d| d.code()).as_deref(),
                    Some("23514"),
                    "{e}"
                ),
            }
        }
    }
    assert!(accepted.is_empty(), "accepted invalid keys {accepted:?}");
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn deferred_release_requires_matching_catalog_identity(pool: PgPool) -> anyhow::Result<()> {
    let signer = publisher_fixture::Signer::register(&pool, "alpha").await?;
    let mut accepted = vec![];
    for (index, (ns, name, version)) in [
        ("alpha", "score", "1.0.0"),
        ("beta", "score", "1.0.1"),
        ("alpha", "other", "1.0.2"),
        ("alpha", "score", "2.0.0"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut tx = pool.begin().await?;
        let id = Uuid::now_v7();
        assert!(
            release(
                &mut tx,
                id,
                "alpha",
                "score",
                &format!("1.0.{index}"),
                signer.key_id()
            )
            .await?
        );
        let result = async {
            catalog(&mut tx, id, ns, name, version).await?;
            tx.commit().await
        }
        .await;
        if index == 0 {
            result?;
        } else if result.is_ok() {
            accepted.push(index);
        }
    }
    assert!(
        accepted.is_empty(),
        "committed mismatched namespace/name/version {accepted:?}"
    );
    let count: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM evaluator_package_claims),
                (SELECT count(*) FROM evaluator_package_releases),
                (SELECT count(*) FROM evaluator_publisher_versions)",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, (1, 1, 1));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_reference_and_owner_claims_follow_commit_or_rollback(
    pool: PgPool,
) -> anyhow::Result<()> {
    let signer = publisher_fixture::Signer::register(&pool, "alpha").await?;
    let grant = PublisherTrust::new(pool.clone(), "alpha")?
        .register(signer.public_pem())
        .await?;
    PublisherTrust::new(pool.clone(), "beta")?
        .register_for_owner(signer.public_pem(), grant.owner_id)
        .await?;
    for (i, (ns, commit)) in [
        ("alpha", true),
        ("alpha", false),
        ("beta", true),
        ("beta", false),
    ]
    .into_iter()
    .enumerate()
    {
        let version = format!("1.0.{i}");
        let mut first = pool.begin().await?;
        let a = Uuid::now_v7();
        let b = Uuid::now_v7();
        assert!(release(&mut first, a, "alpha", "score", &version, signer.key_id()).await?);
        catalog(&mut first, a, "alpha", "score", &version).await?;
        let mut second = pool.begin().await?;
        let attempt = async {
            let inserted = release(&mut second, b, ns, "score", &version, signer.key_id()).await?;
            if inserted {
                catalog(&mut second, b, ns, "score", &version).await?;
                second.commit().await?;
            } else {
                second.rollback().await?;
            }
            Ok::<_, sqlx::Error>(inserted)
        };
        let settle = async {
            wait_for_blocked_transaction(&pool, &mut first).await;
            if commit {
                first.commit().await
            } else {
                first.rollback().await
            }
        };
        let (result, done) = tokio::join!(attempt, settle);
        done?;
        if commit && ns == "beta" {
            let error = result.unwrap_err();
            assert_eq!(
                error.as_database_error().and_then(|e| e.code()).as_deref(),
                Some("VGP01"),
                "{error}"
            );
        } else {
            assert_eq!(result?, !commit);
        }
        let ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT r.attempt_id FROM evaluator_package_releases r
             JOIN evaluators e ON e.id=r.attempt_id
             JOIN evaluator_publisher_versions p ON p.first_attempt_id=e.id
             WHERE r.version=$1",
        )
        .bind(&version)
        .fetch_all(&pool)
        .await?;
        assert_eq!(ids, [if commit { a } else { b }]);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM evaluator_package_claims")
            .fetch_one(&pool)
            .await?,
        4
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_long_references_share_only_committed_groups(
    pool: PgPool,
) -> anyhow::Result<()> {
    for (ns, commit) in [("alpha", true), ("beta", false)] {
        let name = mixed(2048);
        let mut first = pool.begin().await?;
        catalog(&mut first, Uuid::now_v7(), ns, &name, "1.0.0").await?;
        let mut second = pool.begin().await?;
        let attempt = async {
            catalog(&mut second, Uuid::now_v7(), ns, &name, "1.0.1").await?;
            second.commit().await
        };
        let settle = async {
            wait_for_blocked_transaction(&pool, &mut first).await;
            if commit {
                first.commit().await
            } else {
                first.rollback().await
            }
        };
        let (result, done) = tokio::join!(attempt, settle);
        done?;
        result?;
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*),count(DISTINCT e.order_group),
                    (SELECT count(*) FROM evaluator_order_groups WHERE namespace=$1)
             FROM evaluators e JOIN evaluator_order_groups g
               ON e.order_group=g.id AND e.order_head=g.head AND e.namespace=g.namespace
             WHERE e.namespace=$1",
        )
        .bind(ns)
        .fetch_one(&pool)
        .await?;
        assert_eq!(counts, (if commit { 2 } else { 1 }, 1, 1));
    }
    for (statement, code) in [
        (
            "UPDATE evaluators SET order_group=(SELECT id FROM evaluator_order_groups WHERE namespace='beta')
         WHERE namespace='alpha'",
            "42501",
        ),
        (
            "INSERT INTO evaluators(id,namespace,name,version,content_hash,wasm_size_bytes,
         interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,runtime,runtime_version,runtime_fingerprint,order_group)
         SELECT gen_random_uuid(),'gamma',name,version,content_hash,wasm_size_bytes,
         interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,runtime,runtime_version,runtime_fingerprint,order_group
         FROM evaluators WHERE namespace='beta'",
            "23514",
        ),
    ] {
        let err = sqlx::query(statement).execute(&pool).await.unwrap_err();
        assert_eq!(
            err.as_database_error().and_then(|e| e.code()).as_deref(),
            Some(code),
            "{err}"
        );
    }
    Ok(())
}
