//! One upload generation owns an exact object inventory in the disposable
//! control database. A single guarded statement decides publication or
//! conflict. Cleanup can claim only expired or rejected work after writers
//! have stopped. Published generations remain permanently ineligible.

use super::*;

pub(super) fn setup(db: &mut Client) -> Result<()> {
    db.batch_execute(
        "CREATE TABLE staging(
        generation bigint PRIMARY KEY, scope text NOT NULL, inventory text[] NOT NULL,
        request bytea NOT NULL, deadline timestamptz NOT NULL, status text NOT NULL,
        published bigint UNIQUE, writer int NOT NULL);
        CREATE UNIQUE INDEX one_active_upload ON staging(scope,writer)
        WHERE status IN ('writing','published')",
    )?;
    Ok(())
}

/// The fixed fixture always changes one binding page and adds exactly one
/// pack after the seed. This lets us persist every key before the first PUT.
pub(super) fn inventory(scope: &str, generation: i64) -> Vec<String> {
    let mut slots = vec!["packs/0", "entries/0", "catalog/0", "order/0", "bindings/0"];
    if generation == 1 {
        slots.extend(["packs/1", "order/1"]);
    }
    slots
        .into_iter()
        .map(|key| format!("{scope}/{generation}/{key}"))
        .collect()
}

fn validate(scope: &str, generation: i64, keys: &[String]) -> Result<()> {
    ensure!(
        (2..=4).contains(&generation) && keys == inventory(scope, generation),
        "unowned staging inventory"
    );
    Ok(())
}

pub(super) type Snapshot = (i64, Vec<u8>, Vec<u8>);

/// A writer identifies one logical upload. Only its original request can retry.
pub(super) fn reserve(
    db: &mut Client,
    scope: &str,
    generation: i64,
    writer: i32,
    request: &Hash,
) -> Result<Option<Snapshot>> {
    let row = db.query_opt(
        "WITH reserved AS (
        INSERT INTO staging
        SELECT $1,$2,$3,$4,clock_timestamp()+interval '2 minutes','writing',NULL,$5
        WHERE NOT EXISTS (SELECT 1 FROM staging WHERE scope=$2 AND writer=$5
            AND (request<>$4 OR status NOT IN ('cleaned','conflict')))
        RETURNING generation)
        SELECT h.version,h.root,coalesce(p.membership,''::bytea)
        FROM head h LEFT JOIN publications p USING(version) CROSS JOIN reserved WHERE h.scope=1",
        &[
            &generation,
            &scope,
            &inventory(scope, generation),
            &&request[..],
            &writer,
        ],
    )?;
    Ok(row.map(|r| (r.get(0), r.get(1), r.get(2))))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Published,
    Conflict,
    Fenced,
}

/// Lock the head before evaluating the lease so a queued writer cannot
/// publish on the strength of a deadline checked before the wait.
pub(super) fn commit(db: &mut Client, scope: &str, staged: &Staged) -> Result<Outcome> {
    let row = db.query_opt(
        "WITH locked AS MATERIALIZED (
        SELECT version FROM head WHERE scope=1 FOR UPDATE
    ), checked AS MATERIALIZED (
        SELECT version,clock_timestamp() AS checked_at FROM locked
    ), decision AS (
        UPDATE staging s SET status=CASE WHEN l.version=$1 THEN 'published' ELSE 'conflict' END,
            published=CASE WHEN l.version=$1 THEN l.version+1 END
        FROM checked l WHERE s.generation=$2 AND s.scope=$3 AND s.status='writing'
            AND s.request=$4 AND s.deadline>l.checked_at
        RETURNING s.status,s.published
    ), advanced AS (
        UPDATE head h SET version=d.published,root=$5 FROM decision d
        WHERE h.scope=1 AND d.status='published' RETURNING h.version,h.root
    ), saved AS (
        INSERT INTO publications SELECT version,root,$6 FROM advanced RETURNING version
    ) SELECT status,version FROM decision LEFT JOIN saved ON true",
        &[
            &staged.base,
            &staged.generation,
            &scope,
            &&staged.request[..],
            &staged.root,
            &staged.binding,
        ],
    )?;
    let Some(row) = row else {
        return Ok(Outcome::Fenced);
    };
    match (row.get::<_, &str>(0), row.get::<_, Option<i64>>(1)) {
        ("published", Some(v)) if v == staged.base + 1 => Ok(Outcome::Published),
        ("conflict", None) => Ok(Outcome::Conflict),
        _ => anyhow::bail!("inconsistent commit outcome"),
    }
}

/// Move the database deadline deterministically instead of sleeping.
pub(super) fn expire(db: &mut Client, generation: i64) -> Result<()> {
    ensure!(
        db.execute(
            "UPDATE staging SET deadline=clock_timestamp()-interval '1 second'
        WHERE generation=$1 AND status='writing'",
            &[&generation]
        )? == 1,
        "no active lease"
    );
    Ok(())
}

pub(super) fn claim(db: &mut Client, scope: &str, generation: i64) -> Result<Option<Vec<String>>> {
    let row = db.query_opt(
        "UPDATE staging SET status='cleaning'
        WHERE generation=$1 AND scope=$2 AND published IS NULL AND
        (status IN ('conflict','cleaning') OR (status='writing' AND deadline<=clock_timestamp()))
        RETURNING inventory",
        &[&generation, &scope],
    )?;
    let Some(row) = row else { return Ok(None) };
    let keys: Vec<String> = row.get(0);
    validate(scope, generation, &keys)?;
    Ok(Some(keys))
}

/// One cleaner restarts from the durable list after an interrupted delete.
/// No prefix discovery or database transaction spans a storage operation.
pub(super) fn cleanup(
    db: &mut Client,
    reader: &Reader,
    scope: &str,
    generation: i64,
    interrupt: bool,
) -> Result<usize> {
    let keys = claim(db, scope, generation)?.context("cleanup refused")?;
    if interrupt {
        reader.delete_fixture(&keys[0])?;
        return Ok(1);
    }
    for key in &keys {
        reader.delete_fixture(key)?;
    }
    ensure!(
        db.execute(
            "UPDATE staging SET status='cleaned' WHERE generation=$1 AND scope=$2
        AND status='cleaning' AND published IS NULL",
            &[&generation, &scope]
        )? == 1,
        "lost cleanup claim"
    );
    Ok(keys.len())
}

/// Resolve a lost commit acknowledgment without allocating a new version.
pub(super) fn receipt(
    db: &mut Client,
    scope: &str,
    generation: i64,
    request: &Hash,
) -> Result<Option<i64>> {
    Ok(db
        .query_opt(
            "SELECT published FROM staging WHERE scope=$1 AND generation=$2
        AND request=$3 AND status='published'",
            &[&scope, &generation, &&request[..]],
        )?
        .map(|r| r.get(0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_rejects_foreign_incomplete_or_duplicated_keys() {
        let keys = inventory("ours", 2);
        validate("ours", 2, &keys).unwrap();
        assert!(validate("other", 2, &keys).is_err());
        assert!(validate("ours", 3, &keys).is_err());
        assert!(validate("ours", 1, &inventory("ours", 1)).is_err());
        assert!(validate("ours", 2, &keys[1..]).is_err());
        let mut bad = keys.clone();
        bad[4] = keys[0].clone();
        assert!(validate("ours", 2, &bad).is_err());
        bad[4] = "ours/1/packs/0".to_string();
        assert!(validate("ours", 2, &bad).is_err());
    }
}
