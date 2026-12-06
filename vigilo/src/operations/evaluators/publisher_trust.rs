//! Trusted maintenance of evaluator publisher verification keys in the control database.
//!
//! The handle binds one namespace and uses operator-owned database authority.
//! Caller-bound publishing operations never derive this authority. Registration
//! is replayable and revocation preserves the public key and its history.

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
use sha2::{
    Digest,
    Sha384,
};
use sqlx::{
    FromRow,
    PgPool,
};

use super::{
    Database,
    Error,
    bounded,
    namespace,
};
use crate::context::Context;

pub(crate) const MAX_PUBLIC_KEY_PEM_BYTES: u64 = 4096;
const PAGE_ROWS: usize = 64;

/// Metadata for an authorized publisher key, including any revocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, FromRow)]
pub struct PublisherKey {
    /// Namespace in which the key was registered.
    pub namespace: String,
    /// Lowercase SHA-384 fingerprint of the SubjectPublicKeyInfo DER.
    pub key_id: String,
    pub registered_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

/// One bounded page of registered keys, ordered by fingerprint.
#[derive(Debug, Serialize)]
pub struct PublisherKeyPage {
    pub keys: Vec<PublisherKey>,
    /// Pass this fingerprint to `PublisherTrust::list` for the next page.
    pub next: Option<String>,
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
        let der = public_key(public_key_pem)?;
        let key_id = format!("{:x}", Sha384::digest(&der));
        bounded(async {
            let pool = self.database.pool().await?;
            let row = sqlx::query_as::<_, PublisherKey>(
                "INSERT INTO evaluator_publisher_keys AS existing (namespace,key_id,public_key_der)
                 VALUES ($1,$2,$3)
                 ON CONFLICT (namespace,key_id) DO UPDATE SET key_id=EXCLUDED.key_id
                 WHERE existing.revoked_at IS NULL AND existing.public_key_der=EXCLUDED.public_key_der
                 RETURNING namespace,key_id,registered_at,revoked_at",
            )
            .bind(&self.namespace)
            .bind(&key_id)
            .bind(der)
            .fetch_optional(pool)
            .await?;
            Ok(row.ok_or(Error::Conflict("publisher key is revoked or conflicts with existing data"))?)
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
                "SELECT namespace,key_id,registered_at,revoked_at FROM evaluator_publisher_keys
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
        bounded(async {
            let pool = self.database.pool().await?;
            let row = sqlx::query_as::<_, PublisherKey>(
                "UPDATE evaluator_publisher_keys
                 SET revoked_at=COALESCE(revoked_at,GREATEST(registered_at,clock_timestamp()))
                 WHERE namespace=$1 AND key_id=$2
                 RETURNING namespace,key_id,registered_at,revoked_at",
            )
            .bind(&self.namespace)
            .bind(key_id)
            .fetch_optional(pool)
            .await?;
            Ok(row.ok_or(Error::InvalidInput(
                "publisher key is not registered in this namespace",
            ))?)
        })
        .await
    }
}

pub(super) fn validate_id(value: &str) -> Result<(), Error> {
    if value.len() != 96
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error::InvalidInput(
            "publisher key ID must be a lowercase SHA-384 fingerprint",
        ));
    }
    Ok(())
}

fn public_key(pem: &[u8]) -> Result<Vec<u8>, Error> {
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
        assert!(beta.revoke(&first_key.key_id).await.is_err());
        let other_namespace = beta.register(first.as_bytes()).await.unwrap();
        assert_eq!(first_key.key_id, other_namespace.key_id);
        assert_ne!(first_key.namespace, other_namespace.namespace);
        let second_key = alpha.register(second.as_bytes()).await.unwrap();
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
        sqlx::query(
            "INSERT INTO evaluator_publisher_keys (namespace,key_id,public_key_der)
             SELECT 'alpha',lpad(to_hex(i),96,'0'),decode('00','hex') FROM generate_series(1,65) i",
        )
        .execute(&pool)
        .await
        .unwrap();
        let first_page = trust.list(None).await.unwrap();
        assert_eq!(first_page.keys.len(), PAGE_ROWS);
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
