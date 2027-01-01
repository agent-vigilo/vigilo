//! Control-registry storage for the fixed official directory. Read the
//! baseline before resolving current, release the connection, then present
//! the verified observation for a short conditional write. Publication
//! rechecks the accepted policy under a shared lock in its own transaction.
//! Neither discovery nor pinned mirror reads update this state.

use anyhow::{
    Context,
    Result,
    ensure,
};
use sqlx::{
    PgConnection,
    Postgres,
    Transaction,
};

use super::directory::Current;
use crate::contracts::official::{
    Checkpoint,
    SnapshotPin,
};

/// Both digests survive a restart. The signed root links generations and
/// the OCI manifest identifies the exact proof required for offline policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Accepted {
    pub(super) generation: u64,
    pub(super) pin: SnapshotPin,
}

impl Accepted {
    pub(crate) fn baseline(self) -> Checkpoint {
        Checkpoint {
            generation: self.generation,
            digest: self.pin.root.into(),
        }
    }
}

pub(crate) struct Observation {
    pub(super) prior: Option<Accepted>,
    pub(super) current: Current,
}
impl Observation {
    /// Commit the authenticated head independently of later policy or payload
    /// failures. A different concurrent winner requires fresh verification.
    pub(crate) async fn accept(&self, db: &mut sqlx::PgConnection) -> Result<Accepted> {
        let current = self.current;
        ensure!(
            accept(db, self.prior, current).await?,
            "official checkpoint changed, retry at the selected pin"
        );
        let (_, head, pin) = current.parts();
        Ok(Accepted {
            generation: head.generation,
            pin,
        })
    }
}

type Row = (Option<String>, Option<Vec<u8>>, Option<Vec<u8>>);

fn decode(row: Row) -> Result<Option<Accepted>> {
    match row {
        (None, None, None) => Ok(None),
        (Some(generation), Some(manifest), Some(root)) => {
            let generation = generation.parse()?;
            ensure!(generation > 0, "invalid official checkpoint generation");
            let pin = SnapshotPin {
                manifest: manifest.as_slice().try_into()?,
                root: root.as_slice().try_into()?,
            };
            Ok(Some(Accepted { generation, pin }))
        }
        _ => anyhow::bail!("incomplete official directory checkpoint"),
    }
}

/// Only a visible, explicitly empty row means first use. A missing row or
/// missing operator grants must never reset a known baseline.
pub(crate) async fn load(db: &mut PgConnection) -> Result<Option<Accepted>> {
    decode(
        sqlx::query_as(
            "SELECT generation::text,manifest_sha256,root_blake3
        FROM evaluator_official_checkpoint WHERE directory='agent-vigilo/directory'",
        )
        .fetch_one(db)
        .await
        .context("read official directory checkpoint")?,
    )
}

/// Only the source verifier can supply a current observation. A lost race
/// succeeds solely for the identical full pin. On false, revalidate from
/// the winning baseline before attempting any publication.
pub(super) async fn accept(
    db: &mut PgConnection,
    prior: Option<Accepted>,
    current: Current,
) -> Result<bool> {
    let (baseline, head, pin) = current.parts();
    ensure!(
        baseline == prior.map(Accepted::baseline),
        "official checkpoint baseline mismatch"
    );
    let candidate = Accepted {
        generation: head.generation,
        pin,
    };
    if baseline != Some(head) {
        // Numeric spans the wire's full u64 range. Bind decimal text to
        // avoid signed truncation or a floating point conversion.
        let updated = sqlx::query(
            "UPDATE evaluator_official_checkpoint
            SET generation=$1::text::numeric,manifest_sha256=$2,root_blake3=$3
            WHERE directory='agent-vigilo/directory'
              AND generation IS NOT DISTINCT FROM $4::text::numeric
              AND manifest_sha256 IS NOT DISTINCT FROM $5
              AND root_blake3 IS NOT DISTINCT FROM $6",
        )
        .bind(head.generation.to_string())
        .bind(pin.manifest.as_slice())
        .bind(pin.root.as_slice())
        .bind(prior.map(|p| p.generation.to_string()))
        .bind(prior.as_ref().map(|p| p.pin.manifest.as_slice()))
        .bind(prior.as_ref().map(|p| p.pin.root.as_slice()))
        .execute(&mut *db)
        .await
        .context("advance official directory checkpoint")?;
        if updated.rows_affected() == 1 {
            return Ok(true);
        }
    }
    // A separate statement sees a winner that committed during UPDATE.
    Ok(load(db).await? == Some(candidate))
}

/// Hold through the release commit, including when an offline selection
/// predates the very first online observation. Concurrent publishers may
/// share this row. A policy writer must wait for their transactions to end.
pub(crate) async fn fence(
    tx: &mut Transaction<'_, Postgres>,
    expected: Option<Accepted>,
) -> Result<()> {
    let stored = decode(
        sqlx::query_as(
            "SELECT generation::text,manifest_sha256,root_blake3
        FROM evaluator_official_checkpoint WHERE directory='agent-vigilo/directory' FOR SHARE",
        )
        .fetch_one(&mut **tx)
        .await
        .context("lock official directory checkpoint")?,
    )?;
    ensure!(stored == expected, "official directory checkpoint changed");
    Ok(())
}
