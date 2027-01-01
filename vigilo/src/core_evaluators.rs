//! Official evaluator collection discovery and installation.
//!
//! Read-only discovery authenticates OCI or mirror metadata independently
//! of the installation workflow. Each reader shares admission across clones.
//! The embedding host supplies trust roots and owns checkpoint persistence.
//!
//! GitHub Releases supplies a bounded catalog and immutable portable archives.
//! Catalogs select versions; the existing host and registry enforce artifact/ABI
//! validation and immutable publication. Installation is incremental: a failure
//! leaves completed publications intact and rerunning safely resumes. Downloads
//! are sequential and temporary files are removed on success or failure.

use std::{
    collections::{
        HashMap,
        HashSet,
    },
    future::Future,
    sync::Arc,
};

use anyhow::{
    Context as _,
    ensure,
};
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tracing::info;

use crate::{
    context::Context,
    db::tables::evaluators::{
        EvaluatorRuntimeMetadata,
        select_evaluator_runtime_metadata_by_identities,
    },
    evaluator_abi::resolve_declaration,
    evaluator_package::{
        PackageLimits,
        Wit,
    },
    operations::evaluators::SignedOfficialManifest,
};

pub(crate) mod checkpoint;
mod companions;
pub(crate) use companions::{
    Assets as OfficialAssets,
    Companions,
};
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "package admission helpers used by the release verifier"
    )
)]
pub(crate) mod directory;
mod history;
mod http;
mod offline;
mod online;
pub(crate) use signing::Trust;
pub(crate) use source::{
    Reader,
    cases::Access as CaseAccess,
};
#[cfg(feature = "release-verifier")]
pub mod publisher;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "package and case verification used by source qualification"
    )
)]
mod record;
#[cfg(feature = "evaluator-oci-services")]
pub mod rehearsal;
#[cfg_attr(
    not(feature = "evaluator-oci-services"),
    expect(
        dead_code,
        reason = "payload and companion reads used by source qualification"
    )
)]
mod source;
pub(crate) use record::transfer::{
    OfficialMember,
    OriginalProof,
};
mod signing;
use http::response;
pub(crate) use signing::MAX_SIGNATURE_BYTES;
use signing::{
    MANIFEST_NAME,
    SIGNATURE_NAME,
};

const API: &str = "https://api.github.com/repos/agent-vigilo/vigilo";
pub(crate) const MAX_CATALOG: u64 = 4 * 1024 * 1024;
const MAX_RELEASES: u32 = 10;
const FORMAT: &str = "vigilo/core-evaluators/v3";

/// Validates a canonical UTC-date collection identifier for CLI and release tags.
pub(crate) fn parse_collection(value: &str) -> Result<String, String> {
    collection_key(value)
        .map(|_| value.to_owned())
        .map_err(|e| e.to_string())
}

fn collection_key(value: &str) -> anyhow::Result<(chrono::NaiveDate, u32)> {
    let (date, sequence) = value.rsplit_once('.').context("expected YYYY.MM.DD.N")?;
    ensure!(
        date.len() == 10
            && date
                .get(..4)
                .is_some_and(|year| year.bytes().all(|b| b.is_ascii_digit()) && year != "0000"),
        "expected positive four-digit year"
    );
    let date = chrono::NaiveDate::parse_from_str(date, "%Y.%m.%d")?;
    let sequence: u32 = sequence.parse()?;
    ensure!(
        sequence > 0 && value == format!("{}.{sequence}", date.format("%Y.%m.%d")),
        "expected canonical YYYY.MM.DD.N with N >= 1"
    );
    Ok((date, sequence))
}

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    draft: bool,
    prerelease: bool,
    assets: Vec<Asset>,
}

#[derive(Deserialize)]
struct Asset {
    name: String,
    size: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(serde::Serialize))]
struct Catalog {
    format: String,
    collection: String,
    source_commit: String,
    evaluators: Vec<Entry>,
    #[serde(skip)]
    signed: Option<Arc<VerifiedOfficialManifest>>,
    #[serde(skip)]
    earlier: Option<Vec<Release>>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(serde::Serialize))]
struct Entry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cases: Option<companions::Assets>,
    name: String,
    version: String,
    asset: String,
    size_bytes: u64,
    archive_blake3: String,
    artifact_blake3: String,
    wit: Wit,
}

pub(crate) fn valid_hash(value: &str) -> bool {
    valid_hex(value, 64)
}

fn valid_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Only the authenticated catalog parser can issue this receipt. Every entry
/// uses the same signed bytes, so verification and indexing happen once.
pub(crate) struct VerifiedOfficialManifest {
    digest: String,
    signer: blake3::Hash,
    archives: HashMap<String, blake3::Hash>,
    signed: SignedOfficialManifest,
}

impl VerifiedOfficialManifest {
    pub(crate) fn signer_id(&self) -> String {
        self.signer.to_string()
    }

    pub(crate) fn proof(&self) -> (&str, &SignedOfficialManifest) {
        (&self.digest, &self.signed)
    }

    /// Match exact bytes and address before attributing a signature to a package.
    pub(crate) fn verify_archive(
        &self,
        reference: &str,
        archive: blake3::Hash,
    ) -> anyhow::Result<()> {
        if self.archives.get(reference) != Some(&archive) {
            return Err(crate::operations::Error::InvalidInput(
                "official evaluator archive differs from signed manifest",
            )
            .into());
        }
        Ok(())
    }
}

/// A retained original authenticated independently of discovery and later
/// collections. Index once even when several exports share this proof.
pub(crate) struct OriginalCatalog {
    collection: String,
    pub(crate) signed: Arc<VerifiedOfficialManifest>,
    entries: HashMap<String, Entry>,
}

impl OriginalCatalog {
    fn from_trust(
        trust: &Trust,
        proof: SignedOfficialManifest,
        digest: &str,
        signer: &str,
    ) -> anyhow::Result<Self> {
        let catalog =
            Catalog::authenticate_body(trust, proof.manifest, proof.signature, None, u64::MAX)?;
        let signed = catalog.signed.context("missing original official proof")?;
        ensure!(
            signed.digest == digest && signed.signer_id() == signer,
            "official proof attribution differs"
        );
        Ok(Self {
            signed,
            collection: catalog.collection,
            entries: catalog
                .evaluators
                .into_iter()
                .map(|e| (format!("vigilo/{}:{}", e.name, e.version), e))
                .collect(),
        })
    }

    pub(crate) fn verify_member(
        &self,
        reference: &str,
        bytes: u64,
        archive: &str,
        wasm: &str,
        abi: &crate::contracts::evaluator_abi::EvaluatorAbiIdentity,
    ) -> anyhow::Result<(&SignedOfficialManifest, Option<OfficialAssets>)> {
        let entry = self
            .entries
            .get(reference)
            .context("missing signed official release")?;
        ensure!(
            entry.size_bytes == bytes && entry.archive_blake3 == archive,
            "official archive or companion commitments differ"
        );
        verify_artifact(wasm, abi, entry)?;
        Ok((self.signed.proof().1, entry.cases.clone()))
    }
}

impl Catalog {
    /// Index only entries decoded from this exact authenticated catalog. Admission
    /// can then check the reference and digest together without reparsing the JWS.
    fn authenticate(
        trust: &signing::Trust,
        bytes: Vec<u8>,
        signature: Vec<u8>,
        collection: &str,
        archive_bytes: u64,
    ) -> anyhow::Result<Self> {
        Self::authenticate_body(trust, bytes, signature, Some(collection), archive_bytes)
    }

    fn authenticate_body(
        trust: &Trust,
        bytes: Vec<u8>,
        signature: Vec<u8>,
        collection: Option<&str>,
        archive_bytes: u64,
    ) -> anyhow::Result<Self> {
        ensure!(
            bytes.len() as u64 <= MAX_CATALOG && signature.len() as u64 <= MAX_SIGNATURE_BYTES,
            "official proof exceeds limits"
        );
        let signer = trust.verify(&bytes, &signature)?;
        let mut catalog: Self = serde_json::from_slice(&bytes)?;
        collection_key(&catalog.collection)?;
        let archives =
            catalog.validate(collection.unwrap_or(&catalog.collection), archive_bytes)?;
        catalog.signed = Some(Arc::new(VerifiedOfficialManifest {
            digest: blake3::hash(&bytes).to_string(),
            signed: SignedOfficialManifest {
                manifest: bytes,
                signature,
            },
            signer,
            archives,
        }));
        Ok(catalog)
    }

    /// Rejects malformed catalogs before deciding whether their ABI is supported.
    fn validate(
        &self,
        collection: &str,
        archive_bytes: u64,
    ) -> anyhow::Result<HashMap<String, blake3::Hash>> {
        use crate::contracts::{
            evaluator_publication::digest,
            evaluator_ref::{
                MAX_REFERENCE_BYTES,
                validate_identity,
            },
        };
        ensure!(
            self.format == FORMAT && self.collection == collection,
            "catalog format or collection mismatch"
        );
        ensure!(
            valid_hex(&self.source_commit, 40),
            "invalid evaluator source commit"
        );
        ensure!(
            !self.evaluators.is_empty() && self.evaluators.len() <= 1000,
            "catalog must contain 1..=1000 evaluators"
        );
        let mut names = HashSet::with_capacity(self.evaluators.len());
        let mut archives = HashMap::with_capacity(self.evaluators.len());
        for entry in &self.evaluators {
            ensure!(
                "vigilo/:".len() + entry.name.len() + entry.version.len() <= MAX_REFERENCE_BYTES,
                "official evaluator reference exceeds limit"
            );
            validate_identity(&entry.name, &entry.version)?;
            ensure!(
                !entry.version.contains(['-', '+']),
                "expected a stable three-part official version"
            );
            if let Some(c) = &entry.cases {
                c.validate()?;
            }
            ensure!(names.insert(&entry.name), "duplicate evaluator name");
            ensure!(
                entry.asset == format!("{}-{}.tar.gz", entry.name, entry.version),
                "unexpected evaluator asset name"
            );
            ensure!(
                entry.size_bytes > 0 && entry.size_bytes <= archive_bytes,
                "invalid evaluator archive size"
            );
            ensure!(
                valid_hash(&entry.artifact_blake3) && valid_hash(&entry.wit.contract_hash),
                "invalid catalog checksum"
            );
            archives.insert(
                format!("vigilo/{}:{}", entry.name, entry.version),
                digest(&entry.archive_blake3).context("invalid catalog checksum")?,
            );
        }
        Ok(archives)
    }

    fn compatible(&self) -> anyhow::Result<bool> {
        let mut supported = true;
        for entry in &self.evaluators {
            supported &= supported_wit(&entry.wit)?;
        }
        Ok(supported)
    }
}

/// Unknown declarations may be skipped during discovery. A changed
/// contract on an existing adapter is never an incompatibility fallback.
fn supported_wit(wit: &Wit) -> anyhow::Result<bool> {
    let Ok(adapter) = resolve_declaration(&wit.package, &wit.world, &wit.interface, &wit.version)
    else {
        return Ok(false);
    };
    ensure!(
        adapter.identity().contract_hash == wit.contract_hash,
        "catalog changes a supported WIT contract"
    );
    Ok(true)
}

fn asset_url(collection: &str, asset: &str) -> anyhow::Result<reqwest::Url> {
    let mut url = reqwest::Url::parse("https://github.com/agent-vigilo/vigilo/releases/download/")?;
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("invalid release URL"))?
        .pop_if_empty()
        .push(&format!("evaluators/{collection}"))
        .push(asset);
    Ok(url)
}

async fn bounded_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
    limit: u64,
) -> anyhow::Result<T> {
    Ok(serde_json::from_slice(
        &bounded_bytes(response, limit).await?,
    )?)
}

async fn bounded_bytes(mut response: reqwest::Response, limit: u64) -> anyhow::Result<Vec<u8>> {
    ensure!(
        response.content_length().is_none_or(|size| size <= limit),
        "release metadata exceeds byte limit"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            (bytes.len() as u64).saturating_add(chunk.len() as u64) <= limit,
            "release metadata exceeds byte limit"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn collection_releases(releases: Vec<Release>) -> anyhow::Result<Vec<Release>> {
    let mut candidates = Vec::new();
    for release in releases {
        if release.draft || release.prerelease {
            continue;
        }
        if let Some(collection) = release.tag_name.strip_prefix("evaluators/") {
            candidates.push((collection_key(collection)?, release));
        }
    }
    candidates.sort_by_key(|a| std::cmp::Reverse(a.0));
    ensure!(
        candidates.windows(2).all(|pair| pair[0].0 != pair[1].0),
        "duplicate official collection"
    );
    Ok(candidates.into_iter().map(|(_, release)| release).collect())
}

async fn list_releases<F, Fut>(fetch: &mut F) -> anyhow::Result<Vec<Release>>
where
    F: FnMut(reqwest::Url, bool) -> Fut,
    Fut: Future<Output = anyhow::Result<reqwest::Response>>,
{
    let mut releases = Vec::new();
    for page in 1..=MAX_RELEASES {
        let url = format!("{API}/releases?per_page=100&page={page}").parse()?;
        let batch: Vec<Release> = bounded_json(fetch(url, true).await?, 16 * 1024 * 1024).await?;
        let finished = batch.len() < 100;
        releases.extend(batch);
        if finished {
            break;
        }
        ensure!(page < MAX_RELEASES, "release discovery limit reached");
    }

    Ok(releases)
}

async fn read_catalog<F, Fut>(
    release: &Release,
    catalog_blake3: Option<&str>,
    archive_bytes: u64,
    trust: &Trust,
    fetch: &mut F,
) -> anyhow::Result<Catalog>
where
    F: FnMut(reqwest::Url, bool) -> Fut,
    Fut: Future<Output = anyhow::Result<reqwest::Response>>,
{
    let collection = release
        .tag_name
        .strip_prefix("evaluators/")
        .context("invalid evaluator tag")?;
    let manifest_size = asset_size(release, MANIFEST_NAME, MAX_CATALOG)?;
    let signature_size = asset_size(release, SIGNATURE_NAME, MAX_SIGNATURE_BYTES)?;
    let bytes = bounded_bytes(
        fetch(asset_url(collection, MANIFEST_NAME)?, false).await?,
        manifest_size,
    )
    .await?;
    if let Some(expected) = catalog_blake3 {
        ensure!(
            blake3::hash(&bytes).to_hex().as_str() == expected,
            "catalog BLAKE3-256 does not match pin"
        );
    }
    let signature = bounded_bytes(
        fetch(asset_url(collection, SIGNATURE_NAME)?, false).await?,
        signature_size,
    )
    .await?;
    let catalog = Catalog::authenticate(trust, bytes, signature, collection, archive_bytes)?;
    for entry in &catalog.evaluators {
        if let Some(cases) = &entry.cases {
            cases.check_release(release)?;
        }
        ensure!(
            asset_size(release, &entry.asset, archive_bytes)? == entry.size_bytes,
            "catalog archive has a different size"
        );
    }

    Ok(catalog)
}

/// Resolves release metadata independently of transport so selection stays testable offline.
async fn discover<F, Fut>(
    pin: Option<&str>,
    catalog_blake3: Option<&str>,
    archive_bytes: u64,
    trust: &Trust,
    mut fetch: F,
) -> anyhow::Result<Catalog>
where
    F: FnMut(reqwest::Url, bool) -> Fut,
    Fut: Future<Output = anyhow::Result<reqwest::Response>>,
{
    let releases = if let Some(pin) = pin {
        parse_collection(pin).map_err(anyhow::Error::msg)?;
        let mut url = reqwest::Url::parse(&format!("{API}/releases/tags/"))?;
        url.path_segments_mut()
            .unwrap()
            .pop_if_empty()
            .push(&format!("evaluators/{pin}"));
        vec![bounded_json(fetch(url, true).await?, MAX_CATALOG).await?]
    } else {
        list_releases(&mut fetch).await?
    };
    let mut candidates = collection_releases(releases)?.into_iter();
    while let Some(release) = candidates.next() {
        let collection = release.tag_name.strip_prefix("evaluators/").unwrap();
        ensure!(
            pin.is_none_or(|pin| pin == collection),
            "release tag does not match pin"
        );
        let has_asset = |name| release.assets.iter().any(|asset| asset.name == name);
        // A partial current pair is a malformed release even if older assets are present.
        if !has_asset(MANIFEST_NAME)
            && !has_asset(SIGNATURE_NAME)
            && (has_asset("catalog.json")
                || (has_asset("catalog.v2.json") && has_asset("catalog.v2.jws")))
        {
            ensure!(
                pin.is_none(),
                "pinned collection uses an older catalog format"
            );
            continue;
        }
        let mut catalog =
            read_catalog(&release, catalog_blake3, archive_bytes, trust, &mut fetch).await?;
        if catalog.compatible()? {
            if pin.is_none() {
                catalog.earlier = Some(candidates.collect());
            }
            return Ok(catalog);
        }
        ensure!(
            pin.is_none(),
            "pinned collection requires an unsupported evaluator ABI"
        );
    }
    anyhow::bail!(
        "no compatible official evaluator collection found; use --skip-evaluators for database-only setup"
    )
}

fn asset_size(release: &Release, name: &str, max_bytes: u64) -> anyhow::Result<u64> {
    let mut matching = release.assets.iter().filter(|asset| asset.name == name);
    let asset = matching
        .next()
        .with_context(|| format!("release is missing {name}"))?;
    ensure!(
        matching.next().is_none() && (1..=max_bytes).contains(&asset.size),
        "release must contain one bounded {name}"
    );
    Ok(asset.size)
}

/// Summary of a successfully installed official evaluator collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluatorInstallation {
    /// Canonical collection identifier.
    pub collection: String,
    /// Versions inserted by this invocation.
    pub installed: usize,
    /// Matching versions already present, including concurrent insertions.
    pub already_present: usize,
}

/// Installs through the same validation and registry path for library and CLI setup.
pub(crate) async fn install(
    context: &Context,
    pin: Option<&str>,
    catalog_blake3: Option<&str>,
    github_token: Option<&str>,
    limits: PackageLimits,
) -> anyhow::Result<EvaluatorInstallation> {
    limits.validate()?;
    let trust = Trust::bundled()?;
    let client = http::client_builder().build()?;
    install_from_source(context, pin, catalog_blake3, limits, &trust, |url, api| {
        response(&client, url, if api { github_token } else { None })
    })
    .await
}

/// The same installer consumes either official responses or exact test fixtures.
async fn install_from_source<F, Fut>(
    context: &Context,
    pin: Option<&str>,
    catalog_blake3: Option<&str>,
    limits: PackageLimits,
    trust: &Trust,
    mut fetch: F,
) -> anyhow::Result<EvaluatorInstallation>
where
    F: FnMut(reqwest::Url, bool) -> Fut,
    Fut: Future<Output = anyhow::Result<reqwest::Response>>,
{
    let mut catalog =
        discover(pin, catalog_blake3, limits.archive_bytes, trust, &mut fetch).await?;
    info!(collection = %catalog.collection, "installing official core evaluators");
    let db = context.dbr().await?.control().await?;
    let identities = catalog
        .evaluators
        .iter()
        .map(|entry| {
            (
                "vigilo".to_owned(),
                entry.name.clone(),
                entry.version.clone(),
            )
        })
        .collect::<Vec<_>>();
    // One indexed metadata read handles replays without loading stored Wasm.
    let existing = select_evaluator_runtime_metadata_by_identities(db, &identities).await?;
    let installed = history::verify_installed_proofs(db, &catalog, &existing, trust).await?;
    let batches = history::plan(&mut catalog, &installed, trust, &mut fetch).await?;
    let mut outcome = EvaluatorInstallation {
        collection: catalog.collection,
        installed: 0,
        already_present: installed.len(),
    };
    let publisher = crate::operations::evaluators::EvaluatorClient::operator_with_limits(
        context.clone(),
        "vigilo",
        limits,
    )
    .await?;
    for batch in batches {
        let signed = batch.proof.load(trust).await?;
        for index in batch.entries {
            let entry = &catalog.evaluators[index];
            let installed = async {
                let path = tempfile::Builder::new()
                    .suffix(".tar.gz")
                    .tempfile()?
                    .into_temp_path();
                let response = fetch(asset_url(&outcome.collection, &entry.asset)?, false).await?;
                download(response, &path, entry).await?;
                publish_archive(&publisher, path, entry, signed.clone()).await
            }
            .await
            .with_context(|| {
                format!(
                    "install vigilo/{}:{} from {}",
                    entry.name, entry.version, outcome.collection
                )
            })?;
            if installed {
                outcome.installed += 1;
            } else {
                outcome.already_present += 1;
            }
        }
    }
    info!(collection = %outcome.collection, "core evaluator collection installed");
    Ok(outcome)
}

fn verify_installed(existing: &EvaluatorRuntimeMetadata, entry: &Entry) -> anyhow::Result<()> {
    verify_runtime(existing, &entry.artifact_blake3, &entry.wit)
}

pub(crate) fn verify_runtime(
    existing: &EvaluatorRuntimeMetadata,
    artifact: &str,
    wit: &Wit,
) -> anyhow::Result<()> {
    ensure!(
        existing.content_hash == artifact
            && existing.abi_contract_hash == wit.contract_hash
            && existing.interface_name == format!("{}/{}", wit.package, wit.interface)
            && existing.interface_version == wit.version
            && existing.wit_world == wit.world
            && existing.abi_adapter
                == resolve_declaration(&wit.package, &wit.world, &wit.interface, &wit.version)?
                    .identity()
                    .adapter,
        "installed evaluator conflicts with catalog"
    );
    Ok(())
}

/// Validates downloaded package identity against its catalog before registry writes.
async fn publish_archive(
    publisher: &crate::operations::evaluators::EvaluatorClient,
    path: impl AsRef<std::path::Path> + Send + 'static,
    entry: &Entry,
    signed: Arc<VerifiedOfficialManifest>,
) -> anyhow::Result<bool> {
    let file = tokio::fs::File::open(path).await?;
    let package = publisher
        .prepare_input(
            file,
            None,
            true,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    ensure!(
        package.archive_bytes == entry.size_bytes
            && blake3::Hash::from_bytes(*package.archive_blake3())
                .to_hex()
                .as_str()
                == entry.archive_blake3,
        "prepared evaluator archive differs from signed manifest"
    );
    match (&package.external, &entry.cases) {
        (None, None) => {}
        (Some(s), Some(c)) => c.check_summary(s)?,
        _ => anyhow::bail!("signed companion assets and archive disagree"),
    }
    verify_component(&package.component, entry)?;
    let publication = publisher
        .publish(package.with_official_manifest(signed))
        .await?;
    Ok(!publication.reused)
}

/// Streams a bounded archive to an owned temporary path and verifies its checksum.
async fn download(
    mut response: reqwest::Response,
    path: &std::path::Path,
    entry: &Entry,
) -> anyhow::Result<()> {
    let mut file = tokio::fs::File::create(path).await?;
    ensure!(
        response
            .content_length()
            .is_none_or(|size| size == entry.size_bytes),
        "archive content length mismatch"
    );
    let mut digest = blake3::Hasher::new();
    let mut size = 0u64;
    while let Some(chunk) = response.chunk().await? {
        size = size
            .checked_add(chunk.len() as u64)
            .context("archive size overflow")?;
        ensure!(size <= entry.size_bytes, "archive exceeds declared size");
        digest.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    drop(file);
    ensure!(
        size == entry.size_bytes && digest.finalize().to_hex().as_str() == entry.archive_blake3,
        "archive checksum or size mismatch"
    );
    Ok(())
}

fn verify_component(
    component: &crate::context::wasm::Component,
    entry: &Entry,
) -> anyhow::Result<()> {
    ensure!(
        component.name == entry.name && component.version == entry.version,
        "package name or version differs from catalog"
    );
    verify_artifact(&component.wasm_hash, &component.abi, entry)
}

fn verify_artifact(
    hash: &str,
    abi: &crate::contracts::evaluator_abi::EvaluatorAbiIdentity,
    entry: &Entry,
) -> anyhow::Result<()> {
    ensure!(
        hash == entry.artifact_blake3
            && abi.package == entry.wit.package
            && abi.world == entry.wit.world
            && abi.interface == entry.wit.interface
            && abi.version == entry.wit.version
            && abi.contract_hash == entry.wit.contract_hash,
        "package does not match catalog"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
