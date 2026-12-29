//! Permanent registry-wide incident response for original signing fingerprints.
//! Only a trusted operator pool with the dedicated database permission can
//! record an incident. Namespace maintenance and caller clients cannot
//! derive this handle. One timestamp fences all grants without rewriting them.

use super::{
    Database,
    Error,
    bounded,
    publisher_trust::validate_id,
};

/// First committed incident, retained even if the operator retries.
#[derive(Debug, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
pub struct SigningKeyIncident {
    pub key_id: String,
    pub compromised_at: chrono::DateTime<chrono::Utc>,
    /// Database login that first recorded the incident.
    pub recorded_by: String,
    pub reason: String,
}

/// Operator capability for this registry only. Authorize independently of
/// namespace ownership before granting this handle to an incident responder.
#[derive(Clone)]
pub struct RegistrySigningKeys(Database);

impl crate::operations::Client {
    pub fn evaluator_signing_keys(&self) -> RegistrySigningKeys {
        RegistrySigningKeys(Database::Router(self.database.clone()))
    }
}

impl RegistrySigningKeys {
    pub fn new(control: sqlx::PgPool) -> Self {
        Self(Database::Pool(control))
    }
    pub(crate) fn operator(context: crate::context::Context) -> Self {
        Self(Database::Cli(context))
    }

    /// Permanently block grants, signed publication, bundled case admission
    /// and first run acceptance for a known key. Return the original audit
    /// record on retry. Accepted runs and historical proofs are unchanged.
    pub async fn contain_compromise(
        &self,
        key_id: &str,
        reason: &str,
    ) -> Result<SigningKeyIncident, Error> {
        validate_id(key_id)?;
        validate_reason(reason)?;
        bounded(async {
            let incident = sqlx::query_as("SELECT * FROM vigilo_contain_signing_key($1,$2)")
                .bind(key_id)
                .bind(reason)
                .fetch_optional(self.0.pool().await?)
                .await?;
            Ok(incident.ok_or(Error::InvalidInput("unknown registry signing key"))?)
        })
        .await
    }
}

pub(crate) fn validate_reason(reason: &str) -> Result<(), Error> {
    if reason.len() > 64 * 1024 || reason.trim().is_empty() || reason.contains('\0') {
        return Err(Error::InvalidInput(
            "compromise reason must contain text within 64 KiB",
        ));
    }
    Ok(())
}

pub(super) fn admission_error(error: sqlx::Error) -> anyhow::Error {
    if error
        .as_database_error()
        .is_some_and(|db| db.code().as_deref() == Some("VGP02"))
    {
        Error::Conflict("evaluator signing key unavailable").into()
    } else {
        error.into()
    }
}
