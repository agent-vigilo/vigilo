//! Authorized discovery of immutable evaluator suites. A release lookup pins
//! the version and cursor scope. Case reads seek at most two index pages,
//! without reading case bodies. Official pages use the signed index assets.
#[path = "bundled.rs"]
mod bundled;
use serde::Serialize;
use sqlx::types::Json;

use super::{
    Error,
    EvaluatorClient,
    EvaluatorId,
    PageLimits,
    PublicationId,
    State,
    UserContext,
    Uuid,
    bounded,
    db,
};
use crate::evaluator_package::companions::{
    Selection,
    Summary,
};

pub(super) const CASE_PAGE: usize = 256;

#[derive(Clone, Debug, Serialize)]
pub struct CollectionRelease {
    pub evaluator: String,
    pub state: State,
    pub publication_id: PublicationId,
    pub archive_blake3: String,
    pub warning: Option<String>,
}
#[derive(Debug, Serialize)]
pub struct Collection {
    pub name: String,
    pub description: Option<String>,
    pub task_types: Vec<String>,
    pub file_count: usize,
    pub case_count: i32,
}
#[derive(Debug, Serialize)]
pub struct CollectionCase {
    /// Zero-based ordinal within the selected collection.
    pub ordinal: usize,
    pub id: Uuid,
    pub task_type: String,
}
#[derive(Debug, Serialize)]
pub struct CollectionPage<T> {
    pub release: CollectionRelease,
    pub items: Vec<T>,
    pub next: Option<String>,
}
#[derive(Debug, Serialize)]
pub struct CollectionDetails {
    pub release: CollectionRelease,
    pub collection: Collection,
}

struct Resolution {
    id: Uuid,
    release: CollectionRelease,
    summary: Option<Summary>,
    binding: String,
    external_manifest: Option<(String, String, u64)>,
    stage: Uuid,
    secret: Uuid,
    caller: Option<UserContext>,
}
impl Resolution {
    fn collections(&self) -> &[Selection] {
        self.summary.as_ref().map_or(&[], |s| &s.collections)
    }
    fn find(&self, name: &str) -> Result<(usize, &Selection), Error> {
        let mut first = 0;
        for c in self.collections() {
            if c.name == name {
                return Ok((first, c));
            }
            first += c.case_count as usize;
        }
        Err(Error::EvaluatorNotFound(self.release.evaluator.clone()))
    }
    fn describe(&self, c: &Selection) -> Collection {
        Collection {
            name: c.name.clone(),
            description: c.description.clone(),
            file_count: c.file_count,
            case_count: c.case_count,
            task_types: c
                .tasks
                .iter()
                .map(|i| self.summary.as_ref().unwrap().task_types[*i].clone())
                .collect(),
        }
    }
    fn cursor(&self, selection: Option<&str>, pos: usize) -> String {
        let key = blake3::derive_key(
            "vigilo evaluator collection cursor v1",
            self.secret.as_bytes(),
        );
        let scope = serde_json::to_vec(&(
            self.caller.map(|c| (c.tenant_id(), c.actor_id())),
            self.id,
            &self.release.evaluator,
            &self.release.publication_id,
            selection,
            pos,
        ))
        .expect("serializable cursor scope");
        format!("{pos:08x}{}", blake3::keyed_hash(&key, &scope).to_hex())
    }
    fn position(
        &self,
        selection: Option<&str>,
        cursor: Option<&str>,
        count: usize,
    ) -> Result<usize, Error> {
        let Some(value) = cursor else { return Ok(0) };
        value
            .get(..8)
            .and_then(|s| usize::from_str_radix(s, 16).ok())
            .filter(|&p| {
                value.len() == 72 && p > 0 && p < count && value == self.cursor(selection, p)
            })
            .ok_or(Error::InvalidInput("invalid collection cursor"))
    }
    fn page<T: Serialize>(
        self,
        name: Option<&str>,
        start: usize,
        total: usize,
        limits: PageLimits,
        rows: Vec<T>,
    ) -> anyhow::Result<CollectionPage<T>> {
        let mut used = 0;
        let mut items = Vec::new();
        for row in rows {
            used += serde_json::to_vec(&row)?.len();
            if used > limits.bytes as usize {
                break;
            }
            items.push(row);
        }
        if start < total && items.is_empty() {
            return Err(Error::InvalidInput("collection item exceeds page budget").into());
        }
        let end = start + items.len();
        let next = (end < total).then(|| self.cursor(name, end));
        Ok(CollectionPage {
            release: self.release,
            items,
            next,
        })
    }
}

impl EvaluatorClient {
    pub(super) async fn suite_permissions(&self) -> Result<(), Error> {
        if self.caller.is_some() {
            self.validate_release_permissions().await?;
            self.runtime
                .suite_protected
                .get_or_try_init(|| {
                    bounded(async {
                        let pool = self.database.pool().await?;
                        db::validate_table(pool, "evaluator_suite_pages").await
                    })
                })
                .await?;
        }
        Ok(())
    }

    async fn resolve_collection_release(
        &self,
        c: &mut db::Connection,
        id: &EvaluatorId,
    ) -> anyhow::Result<Resolution> {
        let (key, Json(state), publication_id, archive_blake3, suite, secret,official,signer,archive_bytes,binding,attachment) =
            sqlx::query_as::<
                _,
                (
                    Uuid,
                    Json<State>,
                    String,
                    String,
                    Option<Json<Summary>>,
                    Uuid,Option<String>,Option<String>,i64,String,Option<Uuid>,
                ),
            >("SELECT e.id,to_jsonb(e.state),r.publication_id,r.descriptor#>>'{archive,blake3}',r.suite,r.cursor_secret,r.official_manifest_digest,r.official_signer_id,(r.descriptor#>>'{archive,bytes}')::bigint,r.descriptor->>'storage_binding',CASE WHEN r.suite IS NOT NULL THEN vigilo_suite_stage(r.attempt_id,r.official_manifest_digest IS NOT NULL) END
             FROM evaluators e JOIN evaluator_package_releases r ON r.attempt_id=e.id AND e.registry_ref=r.registry_ref
             WHERE e.registry_ref=vigilo_evaluator_reference($1,$2,$3) AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL
             AND (r.publisher_key_id IS NOT NULL OR r.official_manifest_digest IS NOT NULL)")
            .bind(id.namespace())
            .bind(id.name())
            .bind(id.version())
            .fetch_optional(&mut **c)
            .await?
            .ok_or_else(|| Error::EvaluatorNotFound(id.to_string()))?;
        if let Some(summary) = &suite {
            summary.validate(1 << 30)?;
        }
        let warning = match state {
            State::Yanked => Some(format!("{id} is yanked")),
            State::Deprecated => Some(format!("{id} is deprecated")),
            _ => None,
        };
        Ok(Resolution {
            id: key,
            release: CollectionRelease {
                evaluator: id.to_string(),
                state,
                publication_id: publication_id.parse()?,
                archive_blake3,
                warning,
            },
            secret,
            external_manifest: match (official, attachment) {
                (Some(pin), None) => Some((
                    pin,
                    signer.ok_or(Error::Conflict("missing official signer"))?,
                    archive_bytes.try_into()?,
                )),
                _ => None,
            },
            stage: attachment.unwrap_or(key),
            binding,
            summary: suite.map(|v| v.0),
            caller: self.caller,
        })
    }

    /// Return summaries in signed declaration order, with no source paths or bodies.
    pub async fn list_collections(
        &self,
        id: &EvaluatorId,
        limits: PageLimits,
        cursor: Option<&str>,
    ) -> Result<CollectionPage<Collection>, Error> {
        self.suite_permissions().await?;
        bounded(async {
            let mut c = self.connection().await?;
            let r = self.resolve_collection_release(&mut c, id).await?;
            c.finish().await?;
            let count = r.collections().len();
            let start = r.position(None, cursor, count)?;
            let rows = r
                .collections()
                .iter()
                .skip(start)
                .take(limits.rows as usize)
                .map(|v| r.describe(v))
                .collect();
            r.page(None, start, count, limits, rows)
        })
        .await
    }
    pub async fn inspect_collection(
        &self,
        id: &EvaluatorId,
        name: &str,
    ) -> Result<CollectionDetails, Error> {
        self.suite_permissions().await?;
        bounded(async {
            let mut c = self.connection().await?;
            let r = self.resolve_collection_release(&mut c, id).await?;
            c.finish().await?;
            let collection = r.describe(r.find(name)?.1);
            Ok(CollectionDetails {
                release: r.release,
                collection,
            })
        })
        .await
    }

    /// Resolve current access on each request, then seek by absolute suite ordinal.
    pub async fn list_collection_cases(
        &self,
        id: &EvaluatorId,
        name: &str,
        limits: PageLimits,
        cursor: Option<&str>,
    ) -> Result<CollectionPage<CollectionCase>, Error> {
        self.suite_permissions().await?;
        bounded(async {
            let mut c = self.connection().await?;
            let r = self.resolve_collection_release(&mut c, id).await?;
            let (base, selection) = r.find(name)?;
            let count = selection.case_count as usize;
            let start = r.position(Some(name), cursor, count)?;
            let end = count.min(start + limits.rows as usize);
            let first = base + start;
            if r.external_manifest.is_some(){
                c.finish().await?;
                let token=tokio_util::sync::CancellationToken::new();
                let _guard=token.clone().drop_guard();
                let source=self.official_cases(&r,true,&token).await?;
                let summary=r.summary.as_ref().ok_or_else(||Error::EvaluatorNotFound(id.to_string()))?;
                let rows=source.page(summary,base,start,end,self.runtime.options.companions.transfer).await?;
                return r.page(Some(name),start,count,limits,rows)
            }
            let pages = sqlx::query_as::<_, (i32, Json<Vec<(Uuid, String)>>)>("SELECT p.page,p.items FROM evaluator_suite_pages p JOIN evaluators e ON e.id=$4
                 JOIN evaluator_package_releases r ON r.attempt_id=e.id AND e.registry_ref=r.registry_ref
                 WHERE p.attempt_id=$1 AND p.kind='cases' AND p.page BETWEEN $2 AND $3
                 AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL ORDER BY p.page")
                .bind(r.stage)
                .bind((first / CASE_PAGE) as i32)
                .bind(((base + end - 1) / CASE_PAGE) as i32)
                .bind(r.id)
                .fetch_all(&mut *c)
                .await?;
            c.finish().await?;
            let mut rows = Vec::new();
            for ordinal in start..end {
                let n = base + ordinal;
                let (id, task_type) = pages
                    .get(n / CASE_PAGE - first / CASE_PAGE)
                    .filter(|p| p.0 as usize == n / CASE_PAGE)
                    .and_then(|p| p.1.get(n % CASE_PAGE))
                    .ok_or_else(|| Error::EvaluatorNotFound(id.to_string()))?;
                rows.push(CollectionCase {
                    ordinal,
                    id: *id,
                    task_type: task_type.clone(),
                });
            }
            r.page(Some(name), start, count, limits, rows)
        })
        .await
    }
}

#[test]
fn cursor_binds_release_publication_id_and_operation() {
    let mut r = Resolution {
        id: Uuid::now_v7(),
        binding: String::new(),
        external_manifest: None,
        stage: Uuid::now_v7(),
        secret: Uuid::now_v7(),
        caller: None,
        summary: None,
        release: CollectionRelease {
            evaluator: "example/test:1.0.0".into(),
            state: State::Active,
            publication_id: format!("v1:{}", "a".repeat(64)).parse().unwrap(),
            archive_blake3: "b".repeat(64),
            warning: None,
        },
    };
    let cursor = r.cursor(None, 1);
    assert_eq!(r.position(None, Some(&cursor), 2).unwrap(), 1);
    assert!(r.position(Some("cases"), Some(&cursor), 2).is_err());
    r.release.evaluator = "example/test:2.0.0".into();
    assert!(r.position(None, Some(&cursor), 2).is_err());
    r.release.evaluator = "example/test:1.0.0".into();
    r.release.publication_id = format!("v1:{}", "d".repeat(64)).parse().unwrap();
    assert!(r.position(None, Some(&cursor), 2).is_err());
}
