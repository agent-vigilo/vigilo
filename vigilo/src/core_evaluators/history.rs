//! Resolve official versions independently of the current collection signer.
//! Installed releases supply their immutable original proofs in one streamed
//! batch. For missing versions, authenticate prior collections oldest first,
//! retaining only the first matching proof per selected version. Temporary
//! files bound resident memory and are dropped on cancellation or failure.

use futures_util::TryStreamExt;
use tokio::io::AsyncReadExt;

use super::*;

#[derive(Deserialize)]
struct Installed {
    id: uuid::Uuid,
    archive: String,
    bytes: u64,
    #[serde(rename = "pin")]
    _pin: crate::contracts::evaluator_publication::PublicationId,
}

#[derive(sqlx::FromRow)]
struct ProofGroup {
    digest: String,
    signer_id: String,
    manifest: Vec<u8>,
    signature: Vec<u8>,
    releases: sqlx::types::Json<Vec<Installed>>,
}

#[derive(PartialEq)]
pub(super) struct Statement {
    digest: String,
    signer: blake3::Hash,
}

impl VerifiedOfficialManifest {
    fn statement(&self) -> Statement {
        Statement {
            digest: self.digest.clone(),
            signer: self.signer,
        }
    }
}

/// Only an authenticated original can establish continuity. A new collection
/// can change its source revision, but every signed entry field must agree.
pub(super) async fn verify_installed_proofs(
    db: &sqlx::PgPool,
    catalog: &Catalog,
    existing: &[EvaluatorRuntimeMetadata],
    trust: &Trust,
) -> anyhow::Result<HashMap<String, Statement>> {
    if existing.is_empty() {
        return Ok(HashMap::new());
    }
    let selected: HashMap<_, _> = catalog
        .evaluators
        .iter()
        .map(|e| (e.name.as_str(), e))
        .collect();
    let mut pending = HashMap::new();
    for row in existing {
        let entry = selected
            .get(row.name.as_str())
            .context("unknown installed evaluator")?;
        verify_installed(row, entry)?;
        pending.insert(row.id, *entry);
    }
    let mut groups = sqlx::query_as::<_, ProofGroup>(
        "SELECT m.digest,p.signer_id,m.manifest,p.signature,g.releases
         FROM (
            SELECT official_manifest_digest,official_signer_id,
                   jsonb_agg(jsonb_build_object('id',attempt_id,'pin',publication_id,
                       'archive',descriptor#>>'{archive,blake3}',
                       'bytes',descriptor#>'{archive,bytes}')) AS releases
            FROM evaluator_package_releases
            WHERE attempt_id=ANY($1) AND official_manifest_digest IS NOT NULL
            GROUP BY official_manifest_digest,official_signer_id
         ) g JOIN evaluator_official_manifests m ON m.digest=g.official_manifest_digest
         JOIN evaluator_official_proofs p ON p.manifest_digest=m.digest AND p.signer_id=g.official_signer_id"
    )
    .bind(pending.keys().copied().collect::<Vec<_>>())
    .fetch(db);
    let mut installed = HashMap::new();
    let directory = catalog
        .signed
        .as_ref()
        .context("unsigned official catalog")?;
    let current_key = collection_key(&catalog.collection)?;
    while let Some(group) = groups.try_next().await? {
        let original =
            Catalog::authenticate_body(trust, group.manifest, group.signature, None, u64::MAX)?;
        let proof = original.signed.context("missing original proof")?;
        ensure!(
            proof.digest == group.digest && proof.signer_id() == group.signer_id,
            "incorrect official proof attribution"
        );
        let original_key = collection_key(&original.collection)?;

        ensure!(
            original_key < current_key
                || (original_key == current_key
                    && proof.digest == directory.digest
                    && proof.signer == directory.signer),
            "installed evaluator lacks matching official publication evidence"
        );
        let entries: HashMap<_, _> = original
            .evaluators
            .iter()
            .map(|e| (e.name.as_str(), e))
            .collect();
        for release in group.releases.0 {
            let entry = pending
                .remove(&release.id)
                .context("unexpected official release")?;
            let reference = format!("vigilo/{}:{}", entry.name, entry.version);
            proof.verify_archive(
                &reference,
                crate::contracts::evaluator_publication::digest(&release.archive)?,
            )?;
            ensure!(
                entries.get(entry.name.as_str()) == Some(&entry)
                    && release.archive == entry.archive_blake3
                    && release.bytes == entry.size_bytes,
                "installed evaluator lacks matching official publication evidence"
            );
            installed.insert(entry.name.clone(), proof.statement());
        }
    }
    ensure!(
        pending.is_empty(),
        "installed evaluator lacks matching official publication evidence"
    );
    Ok(installed)
}

pub(super) struct Batch {
    pub entries: Vec<usize>,
    pub proof: Proof,
}

pub(super) enum Proof {
    Selected(Arc<VerifiedOfficialManifest>),
    Historical {
        path: tempfile::TempPath,
        signature: Vec<u8>,
        digest: String,
    },
}

impl Proof {
    /// Read each distinct original once for the whole group. Reauthenticate
    /// scratch bytes before handing registry code a verified receipt.
    pub async fn load(self, trust: &Trust) -> anyhow::Result<Arc<VerifiedOfficialManifest>> {
        match self {
            Self::Selected(signed) => Ok(signed),
            Self::Historical {
                path,
                signature,
                digest,
            } => {
                let file = tokio::fs::File::open(&path).await?;
                let mut body = Vec::new();
                file.take(MAX_CATALOG + 1).read_to_end(&mut body).await?;
                let signed = Catalog::authenticate_body(trust, body, signature, None, u64::MAX)?
                    .signed
                    .context("missing historical proof")?;
                ensure!(signed.digest == digest, "historical proof changed");
                Ok(signed)
            }
        }
    }
}

/// Pinned discovery reads a tag directly. Only when a new version needs
/// attribution must its tag also occur in the bounded release listing.
pub(super) async fn plan<F, Fut>(
    catalog: &mut Catalog,
    installed: &HashMap<String, Statement>,
    trust: &Trust,
    fetch: &mut F,
) -> anyhow::Result<Vec<Batch>>
where
    F: FnMut(reqwest::Url, bool) -> Fut,
    Fut: Future<Output = anyhow::Result<reqwest::Response>>,
{
    if installed.len() == catalog.evaluators.len() {
        return Ok(Vec::new());
    }
    let earlier = match catalog.earlier.take() {
        Some(releases) => releases,
        None => {
            let mut releases = collection_releases(list_releases(fetch).await?)?.into_iter();
            let selected = format!("evaluators/{}", catalog.collection);
            releases
                .find(|r| r.tag_name == selected)
                .context("selected collection missing from official history")?;
            releases.collect()
        }
    };
    let selected: HashMap<_, _> = catalog
        .evaluators
        .iter()
        .enumerate()
        .map(|(i, e)| (e.name.as_str(), (i, e)))
        .collect();
    let mut batches = Vec::new();
    let mut seen = HashSet::new();
    let mut versions = HashMap::new();
    for release in earlier.into_iter().rev() {
        let prior = read_catalog(&release, None, u64::MAX, trust, fetch).await?;
        let signed = prior.signed.context("unsigned historical catalog")?;
        let mut entries = Vec::new();
        for entry in &prior.evaluators {
            let Some(&(index, target)) = selected.get(entry.name.as_str()) else {
                continue;
            };
            let version = cargo_metadata::semver::Version::parse(&entry.version)?;
            ensure!(
                version <= cargo_metadata::semver::Version::parse(&target.version)?
                    && versions.get(&index).is_none_or(|last| last <= &version),
                "official evaluator version decreased"
            );
            versions.insert(index, version);
            if target.version != entry.version {
                continue;
            }
            ensure!(target == entry, "conflicting official evaluator history");
            if seen.insert(index) {
                if let Some(origin) = installed.get(&entry.name) {
                    ensure!(
                        *origin == signed.statement(),
                        "conflicting original official manifest"
                    );
                } else {
                    entries.push(index);
                }
            }
        }
        if !entries.is_empty() {
            // Keep at most one scratch descriptor open even when every
            // selected entry comes from a different catalog.
            let (handle, path) = tempfile::NamedTempFile::new()?.into_parts();
            let mut file = tokio::fs::File::from_std(handle);
            file.write_all(&signed.signed.manifest).await?;
            file.flush().await?;
            batches.push(Batch {
                entries,
                proof: Proof::Historical {
                    path,
                    signature: signed.signed.signature.clone(),
                    digest: signed.digest.clone(),
                },
            });
        }
    }
    let signed = catalog.signed.take().context("unsigned official catalog")?;
    let mut entries = Vec::new();
    for (index, entry) in catalog.evaluators.iter().enumerate() {
        if seen.contains(&index) {
            continue;
        }
        if let Some(origin) = installed.get(&entry.name) {
            ensure!(
                *origin == signed.statement(),
                "missing original official manifest"
            );
        } else {
            entries.push(index);
        }
    }
    if !entries.is_empty() {
        batches.push(Batch {
            entries,
            proof: Proof::Selected(signed),
        });
    }
    Ok(batches)
}
