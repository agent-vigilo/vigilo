//! Read-only destination checks. Hosts supply authorized namespaces. The deployment
//! operator can address the registry under its configured database policy.
//! A caller-visible lookup and a registry-wide collision check share one SQL
//! snapshot. No lock or connection spans decoding, suite replay or compilation.
//! A successful report conveys no right to publish or reuse a release.
use std::{
    collections::HashSet,
    path::Path,
    time::Duration,
};

use anyhow::{
    Result,
    ensure,
};
use sqlx::types::Json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    super::{
        EvaluatorService,
        SignedOfficialManifest,
        UserContext,
        bounded,
        namespace,
        publisher_trust,
    },
    Entry,
    Error,
    EvaluatorClient,
    EvaluatorId,
    OriginalProof,
    PublicationEvidence,
    TransferVerification,
    VerifiedTransferEntry,
    registry,
    verify,
};
use crate::contracts::evaluator_abi::MAX_DEPENDENCIES;

#[derive(Clone, Copy)]
pub(super) enum Scope<'a> {
    Authorized(&'a [&'a str]),
    RegistryOperator,
}

impl EvaluatorClient {
    /// Check a local transfer without writing registry data. Operators supply
    /// explicit host-approved namespaces. A user handle can only check its
    /// bound namespace. Call again at use if files or policy may have changed.
    pub async fn preflight_transfer(
        &self,
        root: &Path,
        expected_digest: &str,
        namespaces: &[&str],
        cancel: &CancellationToken,
    ) -> Result<Vec<VerifiedTransferEntry>, Error> {
        if self.caller.is_some() && namespaces != [self.namespace.as_str()] {
            return Err(Error::InvalidInput("transfer outside publication scope"));
        }
        self.check_transfer(root, expected_digest, Scope::Authorized(namespaces), cancel)
            .await
    }

    pub(super) async fn check_transfer(
        &self,
        root: &Path,
        expected_digest: &str,
        scope: Scope<'_>,
        cancel: &CancellationToken,
    ) -> Result<Vec<VerifiedTransferEntry>, Error> {
        if let Scope::Authorized(namespaces) = scope {
            if !(1..=MAX_DEPENDENCIES).contains(&namespaces.len()) {
                return Err(Error::InvalidInput(
                    "expected 1 to 256 authorized namespaces",
                ));
            }
            for name in namespaces {
                namespace(name)?;
            }
        }
        let client = self.clone();
        let work = Box::pin(self.inspect_transfer(
            root,
            expected_digest,
            scope,
            cancel,
            move |proof, digest, signer| client.original_proof(proof, digest, signer),
        ));
        let timeout = Duration::from_secs(self.runtime.options.companions.transfer.staging_seconds);
        tokio::select! { biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = tokio::time::timeout(timeout, work) => result
                .map_err(|e| Error::Dependency(e.into()))?
                .map_err(|e| match e.downcast::<Error>() {
                    Ok(e) => e,
                    Err(e) => Error::Dependency(e),
                }),
        }
    }

    /// Keep original catalog authentication injectable only inside the crate.
    /// Public entry points always use the bundled authority.
    async fn inspect_transfer(
        &self,
        root: &Path,
        expected_digest: &str,
        scope: Scope<'_>,
        cancel: &CancellationToken,
        authenticate: impl Fn(SignedOfficialManifest, &str, &str) -> Result<OriginalProof>
        + Send
        + 'static,
    ) -> Result<Vec<VerifiedTransferEntry>> {
        let options = TransferVerification {
            package_limits: self.runtime.options.package_limits,
            assets: self.runtime.options.assets,
            companions: self.runtime.options.companions,
            ..Default::default()
        };
        let permit = self.runtime.prepare.clone().acquire_owned().await?;
        let path = root.to_owned();
        let digest = expected_digest.to_owned();
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        let (opened, options, permit) = tokio::task::spawn_blocking(move || -> Result<_> {
            let opened = verify::open(&path, &digest, &options, &token, None)?;
            Ok((opened, options, permit))
        })
        .await??;
        let (keys, _) = self
            .destination_keys(&opened.inventory.publications, scope)
            .await?;
        let wasm = self.runtime.wasm().await?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            opened.verify(&options, &keys, authenticate, |input| {
                wasm.prepare_portable(input).map(drop)
            })
        })
        .await?
    }

    pub(in crate::operations::evaluators) async fn destination_rows(
        &self,
        requests: &[serde_json::Value],
    ) -> Result<Vec<(Option<Uuid>, Option<Vec<u8>>)>> {
        Ok(bounded(async {
            let mut conn = self.connection().await?;
            let rows =
                sqlx::query_as::<_, (Option<Uuid>, Option<Vec<u8>>)>(include_str!("preflight.sql"))
                    .bind(Json(&requests))
                    .fetch_all(&mut *conn)
                    .await?;
            conn.finish().await?;
            Ok(rows)
        })
        .await?)
    }

    pub(super) async fn destination_keys(
        &self,
        entries: &[Entry],
        scope: Scope<'_>,
    ) -> Result<(verify::Keys, Vec<registry::Receipt>)> {
        let allowed = match scope {
            Scope::Authorized(names) => Some(names.iter().copied().collect::<HashSet<_>>()),
            Scope::RegistryOperator if self.caller.is_none() => None,
            Scope::RegistryOperator => {
                return Err(Error::InvalidInput("transfer outside publication scope").into());
            }
        };
        let mut requests = Vec::with_capacity(entries.len());
        for (ord, entry) in entries.iter().enumerate() {
            let id = EvaluatorId::parse(&entry.evaluator_ref)?;
            if allowed
                .as_ref()
                .is_some_and(|names| !names.contains(id.namespace()))
            {
                return Err(Error::InvalidInput("transfer outside publication scope").into());
            }
            let (signer, official) = match &entry.publication_evidence {
                PublicationEvidence::Publisher { key_id, .. } => (key_id, false),
                PublicationEvidence::Official { signer_id, .. } => (signer_id, true),
            };
            publisher_trust::validate_id(signer)?;
            requests.push(serde_json::json!({
                "ord":ord, "ns":id.namespace(), "n":id.name(), "v":id.version(),
                "pin":entry.publication_id, "signer":signer, "official":official,
                "suite": entry.cases.is_some(),
            }));
        }
        if self.caller.is_some() {
            self.validate_registry_permissions().await?;
        }
        if entries.iter().any(|e| e.cases.is_some()) {
            self.suite_permissions().await?;
        }
        let store = self.runtime.registry_storage().await?;
        let rows = self.destination_rows(&requests).await?;
        if rows.len() != entries.len() {
            return Err(Error::Conflict("evaluator transfer unavailable or conflicting").into());
        }
        let mut keys = verify::Keys::new();
        let mut existing = Vec::new();
        let mut ids = Vec::new();
        for (entry, (attempt, key)) in entries.iter().zip(rows) {
            if let PublicationEvidence::Publisher { key_id, .. } = &entry.publication_evidence {
                let der = key.ok_or(Error::Conflict("unavailable publisher key"))?;
                keys.insert(
                    (
                        EvaluatorId::parse(&entry.evaluator_ref)?.namespace,
                        key_id.clone(),
                    ),
                    der,
                );
            }
            if let Some(id) = attempt {
                ids.push(id);
                existing.push(entry);
            }
        }
        let receipts = if ids.is_empty() {
            Vec::new()
        } else {
            registry::receipts(self, &ids).await?
        };
        for (entry, row) in existing.into_iter().zip(&receipts) {
            store.validate_member(
                row.registry,
                row.attempt_id,
                &row.binding,
                &row.archive,
                None,
                self.runtime.options.package_limits,
            )?;
            check_existing(entry, row)?;
        }
        Ok((keys, receipts))
    }
}

impl EvaluatorService {
    /// Check a multi-namespace transfer for one authenticated caller. The
    /// embedding host must authorize each namespace independently of the files.
    pub async fn preflight_transfer(
        &self,
        caller: UserContext,
        root: &Path,
        expected_digest: &str,
        namespaces: &[&str],
        cancel: &CancellationToken,
    ) -> Result<Vec<VerifiedTransferEntry>, Error> {
        self.user(caller)
            .check_transfer(root, expected_digest, Scope::Authorized(namespaces), cancel)
            .await
    }
}

fn check_existing(entry: &Entry, row: &registry::Receipt) -> Result<()> {
    row.verify_origin()?;
    // Signatures can differ on re-signing. Both proofs must verify under the
    // same original authority and the retained proof stays untouched.
    let same = match (&entry.publication_evidence, &row.evidence.0) {
        (
            PublicationEvidence::Publisher { key_id: a, .. },
            PublicationEvidence::Publisher { key_id: b, .. },
        ) => a == b,
        (
            PublicationEvidence::Official {
                manifest_digest: a,
                signer_id: x,
                ..
            },
            PublicationEvidence::Official {
                manifest_digest: b,
                signer_id: y,
                ..
            },
        ) => a == b && x == y,
        _ => false,
    };
    ensure!(
        same && row.registry_ref == entry.evaluator_ref
            && row.publication_id == entry.publication_id.to_string()
            && row.archive.bytes == entry.archive_bytes
            && row.archive.blake3 == entry.archive_blake3
            && row.cases.as_deref() == entry.cases.as_ref(),
        Error::Conflict("evaluator transfer differs from installed release")
    );
    Ok(())
}
