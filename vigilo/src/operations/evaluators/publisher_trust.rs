//! Trusted maintenance of evaluator publisher verification keys in the control database.
//!
//! The handle binds one namespace and uses operator-owned database authority.
//! Caller-bound publishing operations never derive this authority. Registration
//! is replayable and revocation preserves the public key and its history.

use std::collections::BTreeSet;

use aws_lc_rs::{
    encoding::AsDer,
    signature::{
        ML_DSA_87,
        ParsedPublicKey,
    },
};
use chrono::{
    DateTime,
    Utc,
};
use rustls::pki_types::{
    SubjectPublicKeyInfoDer,
    pem::PemObject,
};
use serde::Serialize;
use sqlx::{
    FromRow,
    PgPool,
};

use super::{
    Database,
    Error,
    EvaluatorId,
    bounded,
    namespace,
};
use crate::context::Context;

pub(crate) const MAX_PUBLIC_KEY_PEM_BYTES: u64 = 4096;
const PAGE_ROWS: usize = 64;
const MAX_COMPROMISE_VERSIONS: usize = 64;

/// Metadata for an authorized publisher key, including any revocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, FromRow)]
pub struct PublisherKey {
    /// Namespace in which the key was registered.
    pub namespace: String,
    /// Lowercase BLAKE3-256 fingerprint of the canonical SubjectPublicKeyInfo DER.
    pub key_id: String,
    /// Permanent registry-local owner shared by authorized aliases and signing keys.
    pub owner_id: uuid::Uuid,
    pub registered_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
    /// Permanent registry-wide containment, independent of grant revocation.
    pub compromised_at: Option<DateTime<Utc>>,
}

/// One bounded page of registered keys, ordered by fingerprint.
#[derive(Debug, Serialize)]
pub struct PublisherKeyPage {
    pub keys: Vec<PublisherKey>,
    /// Pass this fingerprint to `PublisherTrust::list` for the next page.
    pub next: Option<String>,
}

/// The exact publication scope of a confirmed or suspected key compromise.
#[derive(Debug, Clone, Copy)]
pub enum CompromiseScope<'a> {
    /// Contain every version published with this key in its namespace.
    AllVersions,
    /// Contain up to 64 distinct versions verified against the same key.
    Versions(&'a [EvaluatorId]),
}

/// Validate the explicit incident scope without consulting the registry.
/// The operation uses the ordered pairs for its bounded database query.
pub(crate) fn distinct_versions<'a>(
    namespace: &str,
    ids: &'a [EvaluatorId],
) -> Result<BTreeSet<(&'a str, &'a str)>, Error> {
    if ids.is_empty() || ids.len() > MAX_COMPROMISE_VERSIONS {
        return Err(Error::InvalidInput(
            "select between 1 and 64 evaluator versions",
        ));
    }
    let mut distinct = BTreeSet::new();
    for id in ids {
        if id.namespace() != namespace || !distinct.insert((id.name(), id.version())) {
            return Err(Error::InvalidInput(
                "select distinct evaluator versions in the publisher namespace",
            ));
        }
    }
    Ok(distinct)
}

/// Result of revoking the key and recording containment on the affected versions.
#[derive(Debug, Serialize)]
pub struct PublisherCompromise {
    pub key: PublisherKey,
    /// Versions marked by this call. Prior containment and removals are preserved.
    pub newly_contained_versions: u64,
}

/// Operator authority to manage publisher keys in one evaluator namespace.
/// An embedding application authorizes key maintenance before granting this
/// handle. Use a control database role permitted to manage the namespace.
#[derive(Clone)]
pub struct PublisherTrust {
    database: Database,
    namespace: String,
}

impl crate::operations::Client {
    /// Bind publisher trust maintenance to an explicit namespace.
    pub fn evaluator_publisher_trust(&self, namespace: &str) -> Result<PublisherTrust, Error> {
        PublisherTrust::bound(Database::Router(self.database.clone()), namespace)
    }
}

impl PublisherTrust {
    /// Bind an operator-owned control pool without reading process configuration.
    pub fn new(control: PgPool, namespace: &str) -> Result<Self, Error> {
        Self::bound(Database::Pool(control), namespace)
    }

    pub(crate) fn operator(context: Context, namespace: &str) -> Result<Self, Error> {
        Self::bound(Database::Cli(context), namespace)
    }

    fn bound(database: Database, publication_namespace: &str) -> Result<Self, Error> {
        namespace(publication_namespace)?;
        Ok(Self {
            database,
            namespace: publication_namespace.into(),
        })
    }

    /// Register a public ML-DSA-87 key. An active identical key is idempotent.
    /// A revoked key cannot be reactivated by registering it again.
    pub async fn register(&self, public_key_pem: &[u8]) -> Result<PublisherKey, Error> {
        self.register_key(public_key_pem, None).await
    }

    /// Grant an existing owner's key in this namespace or rotate to a new key.
    /// The operator must authorize both the owner and namespace independently.
    /// Knowing an owner ID is never sufficient authority for a caller.
    pub async fn register_for_owner(
        &self,
        public_key_pem: &[u8],
        owner_id: uuid::Uuid,
    ) -> Result<PublisherKey, Error> {
        if owner_id.is_nil() {
            return Err(Error::InvalidInput("publisher owner ID cannot be nil"));
        }
        self.register_key(public_key_pem, Some(owner_id)).await
    }

    async fn register_key(
        &self,
        public_key_pem: &[u8],
        owner_id: Option<uuid::Uuid>,
    ) -> Result<PublisherKey, Error> {
        let der = public_key(public_key_pem)?;
        let key_id = blake3::hash(&der).to_hex();
        bounded(async {
            let mut tx = self.database.pool().await?.begin().await?;
            let claimed = sqlx::query(
                "INSERT INTO evaluator_publisher_signers(key_id,public_key_der,owner_id)
                 SELECT $1,$2,COALESCE($3,gen_random_uuid())
                 WHERE $3::uuid IS NULL OR EXISTS (
                     SELECT FROM evaluator_publisher_signers WHERE owner_id=$3
                 ) ON CONFLICT (key_id) DO NOTHING",
            )
            .bind(key_id.as_str())
            .bind(&der)
            .bind(owner_id)
            .execute(&mut *tx)
            .await?
            .rows_affected()
                == 1;
            // A second statement sees a concurrent winner after the unique
            // index wait. Exclusive retries may only reuse their own grant.
            let inserted = sqlx::query_as::<_, PublisherKey>(
                "INSERT INTO evaluator_publisher_keys (namespace,key_id,owner_id)
                 SELECT $1,s.key_id,s.owner_id FROM evaluator_publisher_signers s
                 WHERE s.key_id=$2 AND s.public_key_der=$3
                   AND ($5 OR (s.owner_id=$4 AND EXISTS (
                       SELECT FROM evaluator_publisher_keys
                       WHERE key_id=$2 AND revoked_at IS NULL FOR SHARE
                   )))
                 ON CONFLICT (namespace,key_id) DO NOTHING
                 RETURNING namespace,key_id,owner_id,registered_at,revoked_at,NULL::timestamptz AS compromised_at",
            )
            .bind(&self.namespace)
            .bind(key_id.as_str())
            .bind(&der)
            .bind(owner_id)
            .bind(claimed)
            .fetch_optional(&mut *tx)
            .await.map_err(super::signing_keys::admission_error)?;
            let row = match inserted {
                Some(key) => key,
                None => sqlx::query_as::<_, PublisherKey>(
                    "SELECT namespace,key_id,owner_id,registered_at,revoked_at,f.compromised_at
                     FROM evaluator_publisher_keys k
                     JOIN evaluator_publisher_signers s USING (owner_id,key_id)
                     JOIN evaluator_signing_keys f USING (key_id)
                     WHERE namespace=$1 AND key_id=$2 AND public_key_der=$3
                       AND f.compromised_at IS NULL AND ($4::uuid IS NULL OR owner_id=$4) AND revoked_at IS NULL
                     FOR SHARE OF k",
                )
                .bind(&self.namespace)
                .bind(key_id.as_str())
                .bind(der)
                .bind(owner_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(Error::Conflict(
                    "publisher key is revoked or conflicts with publisher ownership",
                ))?,
            };
            tx.commit().await?;
            Ok(row)
        })
        .await
    }

    /// List up to 64 keys in this namespace, including revoked keys.
    pub async fn list(&self, after: Option<&str>) -> Result<PublisherKeyPage, Error> {
        if let Some(after) = after {
            validate_id(after)?;
        }
        bounded(async {
            let pool = self.database.pool().await?;
            let mut keys = sqlx::query_as::<_, PublisherKey>(
                "SELECT namespace,key_id,owner_id,registered_at,revoked_at,compromised_at FROM evaluator_publisher_keys JOIN evaluator_signing_keys USING (key_id)
                 WHERE namespace=$1 AND key_id > $2 ORDER BY key_id LIMIT $3",
            )
            .bind(&self.namespace)
            .bind(after.unwrap_or_default())
            .bind((PAGE_ROWS + 1) as i64)
            .fetch_all(pool)
            .await?;
            let next = if keys.len() > PAGE_ROWS {
                keys.truncate(PAGE_ROWS);
                keys.last().map(|key| key.key_id.clone())
            } else {
                None
            };
            Ok(PublisherKeyPage { keys, next })
        })
        .await
    }

    /// Revoke a key in this namespace. Repeating the call preserves its first
    /// revocation time. Unknown keys and keys from other namespaces fail.
    pub async fn revoke(&self, key_id: &str) -> Result<PublisherKey, Error> {
        validate_id(key_id)?;
        bounded(async { self.revoke_on(self.database.pool().await?, key_id).await }).await
    }

    /// Revoke the key and permanently disable affected versions in one transaction.
    /// The selected versions must be visible and signed by this namespace key.
    /// Whole-key scope requires an operator with complete release and evaluator
    /// visibility. Established reasons and accepted runs retain their records.
    pub async fn contain_compromise(
        &self,
        key_id: &str,
        scope: CompromiseScope<'_>,
        reason: &str,
    ) -> Result<PublisherCompromise, Error> {
        validate_id(key_id)?;
        super::signing_keys::validate_reason(reason)?;
        let (names, versions) = match scope {
            CompromiseScope::AllVersions => (None, None),
            CompromiseScope::Versions(ids) => {
                let distinct = distinct_versions(&self.namespace, ids)?;
                let (names, versions): (Vec<_>, Vec<_>) = distinct.into_iter().unzip();
                (Some(names), Some(versions))
            }
        };

        bounded(async {
            let mut tx = self.database.pool().await?.begin().await?;
            let key = self.revoke_on(&mut *tx, key_id).await?;
            if names.is_none() {
                // PostgreSQL aborts instead of silently filtering an all-version incident.
                sqlx::query("SET LOCAL row_security = off").execute(&mut *tx).await?;
            }
            let changed = sqlx::query(
                "WITH affected AS MATERIALIZED (
                   SELECT e.id FROM evaluator_package_releases r JOIN evaluators e
                     ON e.id=r.attempt_id AND (e.namespace,e.name,e.version)=(r.namespace,r.name,r.version)
                   WHERE r.namespace=$1 AND r.publisher_key_id=$2
                     AND ($3::text[] IS NULL OR (r.name,r.version) IN (SELECT * FROM unnest($3,$4::text[])))
                     AND e.publisher_compromised_at IS NULL
                   ORDER BY e.id FOR NO KEY UPDATE OF e
                 )
                 UPDATE evaluators e SET state=CASE WHEN e.state='removed' THEN e.state ELSE 'disabled' END, state_reason=$5,
                     publisher_compromised_at=statement_timestamp(), updated_at=statement_timestamp()
                 FROM affected WHERE e.id=affected.id",
            )
            .bind(&self.namespace)
            .bind(key_id)
            .bind(&names)
            .bind(&versions)
            .bind(reason)
            .execute(&mut *tx)
            .await?;
            let (matched, covered): (i64, i64) = sqlx::query_as(
                "SELECT count(*), count(*) FILTER (WHERE e.publisher_compromised_at IS NOT NULL)
                 FROM evaluator_package_releases r LEFT JOIN evaluators e
                   ON e.id=r.attempt_id AND (e.namespace,e.name,e.version)=(r.namespace,r.name,r.version)
                 WHERE r.namespace=$1 AND r.publisher_key_id=$2
                   AND ($3::text[] IS NULL OR (r.name,r.version) IN (SELECT * FROM unnest($3,$4::text[])))",
            )
            .bind(&self.namespace)
            .bind(key_id)
            .bind(&names)
            .bind(&versions)
            .fetch_one(&mut *tx)
            .await?;
            if names.as_ref().is_some_and(|names| matched != names.len() as i64) {
                return Err(Error::InvalidInput("selected versions must be published by this key in this namespace").into());
            }
            if covered != matched {
                return Err(Error::Conflict("publisher compromise could not cover every affected version").into());
            }
            tx.commit().await?;
            Ok(PublisherCompromise { key, newly_contained_versions: changed.rows_affected() })
        })
        .await
    }

    async fn revoke_on<'e>(
        &self,
        db: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
        key_id: &str,
    ) -> anyhow::Result<PublisherKey> {
        let row = sqlx::query_as::<_, PublisherKey>(
            "UPDATE evaluator_publisher_keys
             SET revoked_at=COALESCE(revoked_at,GREATEST(registered_at,clock_timestamp()))
             WHERE namespace=$1 AND key_id=$2
             RETURNING namespace,key_id,owner_id,registered_at,revoked_at,
                (SELECT compromised_at FROM evaluator_signing_keys WHERE key_id=$2) AS compromised_at",
        )
        .bind(&self.namespace)
        .bind(key_id)
        .fetch_optional(db)
        .await?;
        Ok(row.ok_or(Error::InvalidInput(
            "publisher key is not registered in this namespace",
        ))?)
    }
}

pub(crate) fn validate_id(value: &str) -> Result<(), Error> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::InvalidInput(
            "publisher key ID must be a lowercase BLAKE3-256 fingerprint",
        ));
    }
    Ok(())
}

pub(crate) fn public_key(pem: &[u8]) -> Result<Vec<u8>, Error> {
    let invalid = || Error::InvalidInput("expected one ML-DSA-87 public key in PEM format");
    if pem.len() as u64 > MAX_PUBLIC_KEY_PEM_BYTES {
        return Err(invalid());
    }
    let text = std::str::from_utf8(pem).map_err(|_| invalid())?.trim();
    let body = text
        .strip_prefix("-----BEGIN PUBLIC KEY-----")
        .and_then(|text| text.strip_suffix("-----END PUBLIC KEY-----"))
        .ok_or_else(invalid)?;
    if !body.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || byte.is_ascii_whitespace() || b"+/=".contains(&byte)
    }) {
        return Err(invalid());
    }
    let encoded =
        SubjectPublicKeyInfoDer::from_pem_slice(text.as_bytes()).map_err(|_| invalid())?;
    let parsed = ParsedPublicKey::new(&ML_DSA_87, encoded.as_ref()).map_err(|_| invalid())?;
    let canonical = parsed.as_der().map_err(|_| invalid())?;
    if canonical.as_ref() != encoded.as_ref() {
        return Err(invalid());
    }
    Ok(canonical.as_ref().to_vec())
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{
        KeyPair as _,
        ML_DSA_65_SIGNING,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
        PqdsaSigningAlgorithm,
    };
    use base64::{
        Engine as _,
        engine::general_purpose::STANDARD,
    };

    use super::*;

    fn fixture(algorithm: &'static PqdsaSigningAlgorithm) -> String {
        let key = PqdsaKeyPair::generate(algorithm).unwrap();
        let der = key.public_key().as_der().unwrap();
        format!(
            "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
            STANDARD.encode(der.as_ref())
        )
    }

    #[test]
    fn requires_exactly_one_ml_dsa_87_public_pem() {
        let valid = fixture(&ML_DSA_87_SIGNING);
        assert!(public_key(valid.as_bytes()).is_ok());
        for invalid in [
            String::new(),
            fixture(&ML_DSA_65_SIGNING),
            format!("{valid}{valid}"),
            format!("{valid}-----BEGIN PRIVATE KEY-----\nAA==\n-----END PRIVATE KEY-----"),
            "a".repeat(MAX_PUBLIC_KEY_PEM_BYTES as usize + 1),
        ] {
            assert!(matches!(
                public_key(invalid.as_bytes()),
                Err(Error::InvalidInput(_))
            ));
        }
    }

    #[test]
    fn key_ids_require_lowercase_blake3_256_hex() {
        assert!(validate_id(&"ab".repeat(32)).is_ok());
        for id in [
            "a".repeat(63),
            "a".repeat(65),
            "a".repeat(96),
            "AB".repeat(32),
        ] {
            assert!(matches!(validate_id(&id), Err(Error::InvalidInput(_))));
        }
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires PostgreSQL"]
    async fn publisher_trust_rotates_keys_and_fences_namespaces(pool: PgPool) {
        let alpha = PublisherTrust::new(pool.clone(), "alpha").unwrap();
        let beta = PublisherTrust::new(pool.clone(), "beta").unwrap();
        let first = fixture(&ML_DSA_87_SIGNING);
        let second = fixture(&ML_DSA_87_SIGNING);
        assert!(matches!(
            alpha.register(b"invalid").await,
            Err(Error::InvalidInput(_))
        ));

        let (a, b) = tokio::join!(
            alpha.register(first.as_bytes()),
            alpha.register(first.as_bytes())
        );
        let first_key = a.unwrap();
        assert_eq!(first_key, b.unwrap());
        let der = public_key(first.as_bytes()).unwrap();
        assert_eq!(first_key.key_id, blake3::hash(&der).to_hex().as_str());
        let wrapped = first.replace('\n', "\r\n");
        assert_eq!(alpha.register(wrapped.as_bytes()).await.unwrap(), first_key);
        assert!(beta.revoke(&first_key.key_id).await.is_err());
        assert!(matches!(
            beta.register(first.as_bytes()).await,
            Err(Error::Conflict(_))
        ));
        let other_namespace = beta
            .register_for_owner(first.as_bytes(), first_key.owner_id)
            .await
            .unwrap();
        assert_eq!(other_namespace.owner_id, first_key.owner_id);
        assert_eq!(first_key.key_id, other_namespace.key_id);
        assert_ne!(first_key.namespace, other_namespace.namespace);
        assert!(matches!(
            alpha
                .register_for_owner(second.as_bytes(), uuid::Uuid::now_v7())
                .await,
            Err(Error::Conflict(_))
        ));
        let second_key = alpha
            .register_for_owner(second.as_bytes(), first_key.owner_id)
            .await
            .unwrap();
        assert_eq!(second_key.owner_id, first_key.owner_id);
        assert_ne!(first_key.key_id, second_key.key_id);
        assert!(second_key.revoked_at.is_none());

        let revoked = alpha.revoke(&first_key.key_id).await.unwrap();
        assert!(revoked.revoked_at.is_some());
        assert_eq!(alpha.revoke(&first_key.key_id).await.unwrap(), revoked);
        assert!(matches!(
            alpha.register(first.as_bytes()).await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(alpha.list(None).await.unwrap().keys.len(), 2);
        assert_eq!(beta.list(None).await.unwrap().keys, vec![other_namespace]);
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires PostgreSQL"]
    async fn publisher_trust_pages_and_requires_database_authority(pool: PgPool) {
        let trust = PublisherTrust::new(pool.clone(), "alpha").unwrap();
        let pem = fixture(&ML_DSA_87_SIGNING);
        let key = trust.register(pem.as_bytes()).await.unwrap();
        assert!(
            sqlx::query("INSERT INTO evaluator_publisher_signers (key_id,public_key_der) VALUES (repeat('0',96),decode('00','hex'))")
                .execute(&pool)
                .await
                .is_err()
        );
        sqlx::query(
            "WITH seeded AS (
                 INSERT INTO evaluator_publisher_signers (key_id,public_key_der)
                 SELECT lpad(to_hex(i),64,'0'),decode('00','hex') FROM generate_series(1,65) i
                 RETURNING key_id,owner_id
             ) INSERT INTO evaluator_publisher_keys (namespace,key_id,owner_id)
               SELECT 'alpha',key_id,owner_id FROM seeded",
        )
        .execute(&pool)
        .await
        .unwrap();
        let first_page = trust.list(None).await.unwrap();
        assert_eq!(first_page.keys.len(), PAGE_ROWS);
        assert_eq!(
            first_page.next.as_deref(),
            first_page.keys.last().map(|key| key.key_id.as_str())
        );
        let second_page = trust.list(first_page.next.as_deref()).await.unwrap();
        assert_eq!(second_page.keys.len(), 2);
        assert!(second_page.next.is_none());
        assert!(matches!(
            trust.list(Some("not-a-fingerprint")).await,
            Err(Error::InvalidInput(_))
        ));

        let restricted = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|connection, _| {
                Box::pin(async move {
                    sqlx::query("SET ROLE pg_read_all_data")
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            })
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let unauthorized = PublisherTrust::new(restricted, "alpha").unwrap();
        assert!(unauthorized.list(None).await.unwrap().keys.is_empty());
        assert!(unauthorized.register(pem.as_bytes()).await.is_err());
        assert!(unauthorized.revoke(&key.key_id).await.is_err());
        assert_eq!(trust.register(pem.as_bytes()).await.unwrap(), key);
    }
}
