//! Traverse real registry pages under a restricted role. The independent oracle
//! orders full ASCII values and knows nothing about database sort keys.
use super::*;

async fn traverse(pool: PgPool, prefix: String) -> anyhow::Result<()> {
    let mut source = vec![];
    for n in ["A", "a", "a-", "a0", "a_", "aa", "Z", "z"] {
        for v in ["1.0.0", "1.0.0+a", "1.0.0-X", "1.0.2", "1.0.10"] {
            source.push((n.to_owned(), v.to_owned()));
        }
    }
    for len in [2040, 2041, 2042] {
        source.push(("k".repeat(len), "1.0.0".to_owned()));
    }
    for i in 0..45 {
        source.push((format!("{prefix}{i:02}"), "1.0.0".to_owned()));
        source.push(("v".to_owned(), format!("1.0.0+{}{i:02}", "x".repeat(4084))));
    }
    let mut expected = vec![];
    for (i, (name, version)) in source.iter().enumerate() {
        let mut row = draft("x", name, version, i as u8);
        let matches = i % 3 == 0;
        let hidden = i % 7 == 0;
        row.description = Some(if matches { "Needle" } else { "other" }.into());
        row.tags = json!([if hidden { "hidden" } else { "visible" }]);
        crate::db::tables::evaluators::insert_evaluator(&pool, &row)
            .await?
            .unwrap();
        if !hidden {
            expected.push((name.clone(), version.clone(), matches));
        }
    }
    expected.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    // Role and policies share a rollback-only transaction, even on assertion failure.
    let role = format!("page_{}", Uuid::now_v7().simple());
    let mut tx = pool.begin().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role}; GRANT USAGE ON SCHEMA public TO {role};
         GRANT SELECT ON evaluators TO {role};
         ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
         CREATE POLICY pages ON evaluators FOR SELECT TO {role} USING(tags ? 'visible');
         SET LOCAL ROLE {role};"
    )))
    .execute(&mut *tx)
    .await?;
    for (filter, size, bytes) in [
        (None, 20, 8388608),
        (Some("nEeDle"), 3, 12500),
        (Some("needle"), 1, 8388608),
    ] {
        let oracle: Vec<_> = expected
            .iter()
            .filter(|r| filter.is_none() || r.2)
            .map(|r| (&r.0, &r.1))
            .collect();
        let mut seen = 0;
        let mut cursor = None;
        loop {
            let (result, calls) = record_queries(db::page(
                &mut tx,
                "x",
                filter,
                PageLimits::new(size, bytes)?,
                cursor.as_ref(),
            ))
            .await;
            let page = result?;
            assert_eq!(calls.len(), 1);
            assert!(!page.items.is_empty() && page.items.len() <= size as usize);
            assert!(serde_json::to_vec(&page.items)?.len() <= bytes as usize);
            for item in &page.items {
                assert_eq!((&item.name, &item.version), oracle[seen], "row {seen}");
                seen += 1;
            }
            let Some(next) = page.next else { break };
            assert!(seen < oracle.len());
            assert!(
                db::page(
                    &mut tx,
                    "x",
                    Some("different"),
                    PageLimits::default(),
                    Some(&next)
                )
                .await
                .is_err()
            );
            cursor = Some(Cursor::parse(next.as_str())?);
        }
        assert_eq!(seen, oracle.len());
    }
    tx.rollback().await?;
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn exact_cursor_order_visibility_filters_and_bytes(pool: PgPool) -> anyhow::Result<()> {
    traverse(pool, "n".repeat(4086)).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn cursor_traverses_incompressible_shared_prefixes(pool: PgPool) -> anyhow::Result<()> {
    traverse(pool, super::registry_keys::mixed(4086)).await
}
