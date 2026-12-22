//! Portable evaluator release packages.
//!
//! The versioned manifest fixes the Wasm identity and any README dependencies.
//! Readers enforce independent compressed and expanded limits, verify digests,
//! and never extract a tar archive onto disk. Writers produce deterministic
//! archives and install them atomically. Source compilation stays in the Wasm host.

use std::{
    collections::BTreeMap,
    fs,
    io::{
        Read,
        Write,
    },
    path::Path,
};

use anyhow::{
    Context,
    ensure,
};
use flate2::{
    Compression,
    GzBuilder,
    read::MultiGzDecoder,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::Value;

use crate::{
    contracts::evaluator_abi::EvaluatorAbiIdentity,
    evaluator_abi::resolve_declaration,
};

#[path = "evaluator_package/assets.rs"]
pub(crate) mod assets;
#[path = "evaluator_package/companions.rs"]
pub(crate) mod companions;
#[path = "evaluator_package/limits.rs"]
mod limits;

pub(crate) use assets::{
    Files,
    read_source,
};
pub(crate) use limits::MAX_MANIFEST;
pub use limits::PackageLimits;

const FORMAT: &str = "vigilo/evaluator-package/v1";
const DOCUMENTED_FORMAT: &str = "vigilo/evaluator-package/v2";
pub(crate) const MANIFEST: &str = "Vigilo.toml";
pub(crate) const WASM: &str = "evaluator.wasm";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: String,
    package: Package,
    artifact: Artifact,
    wit: Wit,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    files: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cases: Option<companions::Summary>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Package {
    name: String,
    version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    metadata: toml::Table,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    path: String,
    blake3: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Wit {
    pub(crate) package: String,
    pub(crate) world: String,
    pub(crate) interface: String,
    pub(crate) version: String,
    pub(crate) contract_hash: String,
}

/// Verified package bytes and metadata, ready for host ABI compilation.
pub(crate) struct PackageInput {
    pub name: String,
    pub version: String,
    pub description: Option<String>,
    pub tags: Value,
    pub metadata: Value,
    pub abi: EvaluatorAbiIdentity,
    pub wasm: Vec<u8>,
}

/// Verified package contents and their logical identity.
pub(crate) struct VerifiedPackage {
    pub(crate) input: PackageInput,
    pub(crate) files: Files,
    pub(crate) summary: PackageSummary,
    linked_manifest: Option<Vec<u8>>,
}

impl VerifiedPackage {
    /// The registry serves the exact manifest when the README links to it.
    /// Keep it outside the optional member table used to verify the tarball.
    pub(crate) fn take_served_files(&mut self) -> Files {
        let mut files = std::mem::take(&mut self.files);
        if let Some(manifest) = self.linked_manifest.take() {
            files.insert(MANIFEST.into(), manifest);
        }
        files
    }
}

/// Package facts for preflight and collection indexing.
#[derive(Serialize)]
pub(crate) struct PackageSummary {
    name: String,
    version: String,
    artifact_blake3: String,
    wit: Wit,
    files: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cases: Option<companions::Summary>,
    pub(crate) fingerprint: String,
}

/// Returns None only for a source directory.
pub(crate) fn load(path: &Path, limits: PackageLimits) -> anyhow::Result<Option<VerifiedPackage>> {
    limits.validate()?;
    if !path.is_dir() {
        let file = fs::File::open(path)?;
        ensure!(
            file.metadata()?.is_file() && file.metadata()?.len() <= limits.archive_bytes,
            "archive exceeds byte limit or is not a regular file"
        );
        return load_archive(file, limits).map(Some);
    }
    let bytes = read_file(&path.join(MANIFEST), MAX_MANIFEST)?;
    let text = std::str::from_utf8(&bytes)?;
    let value: toml::Value = toml::from_str(text)?;
    if value.get("format").is_none() && value.get("artifact").is_none() {
        return Ok(None);
    }
    let manifest: Manifest = toml::from_str(text)?;
    let files = assets::read_declared(path, manifest.files.keys(), limits)?;
    let wasm = read_file(&path.join(WASM), limits.wasm_bytes)?;
    ensure!(
        manifest.cases.is_none(),
        "a bundled release must be verified with its companion"
    );
    verify(manifest, wasm, files, limits, Some(bytes)).map(Some)
}

pub(crate) fn read_file(path: &Path, limit: u64) -> anyhow::Result<Vec<u8>> {
    let metadata =
        fs::symlink_metadata(path).with_context(|| format!("inspect {}", path.display()))?;
    ensure!(
        metadata.is_file(),
        "package member must be a regular file: {}",
        path.display()
    );
    ensure!(
        metadata.len() <= limit,
        "package member exceeds byte limit: {}",
        path.display()
    );
    read_bounded(fs::File::open(path)?, limit)
}

pub(crate) fn read_bounded(reader: impl Read, limit: u64) -> anyhow::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= limit,
        "package member exceeds byte limit"
    );
    Ok(bytes)
}

/// Verify a portable archive supplied by a host without opening any member path.
pub(crate) fn load_archive(
    reader: impl Read,
    limits: PackageLimits,
) -> anyhow::Result<VerifiedPackage> {
    let package = decode(reader, limits)?;
    ensure!(
        package.summary.cases.is_none(),
        "archive-only publication cannot retain bundled cases"
    );
    Ok(package)
}

pub(crate) fn decode(reader: impl Read, limits: PackageLimits) -> anyhow::Result<VerifiedPackage> {
    let mut members = archive_members(reader, limits)?;
    let manifest = members.remove(MANIFEST).context("missing Vigilo.toml")?;
    let wasm = members.remove(WASM).context("missing evaluator.wasm")?;
    verify(
        toml::from_str(std::str::from_utf8(&manifest)?)?,
        wasm,
        members,
        limits,
        Some(manifest),
    )
}

fn archive_members(reader: impl Read, limits: PackageLimits) -> anyhow::Result<Files> {
    let expanded = limits.expanded_bytes()?;
    let decoder = MultiGzDecoder::new(reader.take(limits.archive_bytes + 1));
    let mut archive = tar::Archive::new(decoder.take(expanded + 1));
    let mut members = Files::new();
    let mut remaining = limits.documentation_bytes;
    for entry in archive.entries()?.raw(true) {
        let mut entry = entry?;
        ensure!(
            entry.header().entry_type().is_file(),
            "archive members must be regular files"
        );
        ensure!(
            (members.len() as u64) < limits.file_count,
            "package exceeds file count limit"
        );
        let name = String::from_utf8(entry.path_bytes().into_owned())?;
        ensure!(
            !members.contains_key(&name),
            "duplicate archive member: {name}"
        );
        let limit = match name.as_str() {
            MANIFEST => MAX_MANIFEST,
            WASM => limits.wasm_bytes,
            _ => assets::limit(&name, limits)?.min(remaining),
        };
        ensure!(
            entry.size() <= limit,
            "archive member exceeds byte limit: {name}"
        );
        let bytes = read_bounded(&mut entry, limit)?;
        ensure!(
            bytes.len() as u64 == entry.size(),
            "truncated archive member: {name}"
        );
        if !matches!(name.as_str(), MANIFEST | WASM) {
            remaining -= bytes.len() as u64;
        }
        members.insert(name, bytes);
    }
    // Drain gzip to validate its checksum and reject trailing payloads or bombs.
    let mut reader = archive.into_inner();
    let mut buffer = [0; 8192];
    loop {
        let size = reader.read(&mut buffer)?;
        if size == 0 {
            break;
        }
        ensure!(
            buffer[..size].iter().all(|byte| *byte == 0),
            "unexpected trailing archive data"
        );
    }
    ensure!(reader.limit() > 0, "expanded archive exceeds byte limit");
    ensure!(
        reader.get_ref().get_ref().limit() > 0,
        "compressed archive exceeds byte limit"
    );
    Ok(members)
}

pub(crate) fn validate_identity(name: &str, version: &str) -> anyhow::Result<()> {
    ensure!(
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "invalid evaluator package name"
    );
    cargo_metadata::semver::Version::parse(version).context("invalid evaluator package version")?;
    Ok(())
}

fn verify(
    manifest: Manifest,
    wasm: Vec<u8>,
    files: Files,
    limits: PackageLimits,
    manifest_bytes: Option<Vec<u8>>,
) -> anyhow::Result<VerifiedPackage> {
    ensure!(
        match manifest.format.as_str() {
            FORMAT => manifest.files.is_empty() && files.is_empty(),
            DOCUMENTED_FORMAT => !manifest.files.is_empty() && !files.is_empty(),
            _ => false,
        },
        "unsupported evaluator package format or file layout"
    );
    if let Some(cases) = &manifest.cases {
        cases.validate(1 << 30)?;
        let text = toml::to_string_pretty(&manifest)?;
        let start = text.find("\n[cases]\n").context("missing cases section")? + 1;
        ensure!(
            text.len() - start <= 256 * 1024,
            "companion summaries exceed 256 KiB"
        );
        if let Some(actual) = &manifest_bytes {
            ensure!(actual == text.as_bytes(), "noncanonical companion manifest");
        }
    }
    let links_manifest = assets::validate(&files, limits)?;
    ensure!(
        manifest.files.len() == files.len()
            && files.iter().all(|(path, bytes)| manifest
                .files
                .get(path)
                .is_some_and(|digest| blake3::hash(bytes).to_hex().as_str() == digest)),
        "evaluator package file manifest or digest mismatch"
    );
    validate_identity(&manifest.package.name, &manifest.package.version)?;
    ensure!(
        manifest.artifact.path == WASM,
        "artifact path must be evaluator.wasm"
    );
    ensure!(
        blake3::hash(&wasm).to_hex().as_str() == manifest.artifact.blake3,
        "evaluator artifact hash mismatch"
    );
    let wit = &manifest.wit;
    let abi = resolve_declaration(&wit.package, &wit.world, &wit.interface, &wit.version)?
        .identity()
        .clone();
    ensure!(
        abi.contract_hash == wit.contract_hash,
        "evaluator WIT contract hash mismatch"
    );
    // Canonical TOML comes from the typed manifest and ordered maps. Lengths,
    // member order, timestamps, and other tar/gzip framing are not hashed.
    let canonical = toml::to_string(&manifest)?;
    let mut hash = blake3::Hasher::new_derive_key("vigilo evaluator package fingerprint v1");
    hash.update(canonical.as_bytes());
    let summary = PackageSummary {
        name: manifest.package.name.clone(),
        version: manifest.package.version.clone(),
        artifact_blake3: manifest.artifact.blake3,
        wit: manifest.wit,
        files: manifest.files,
        cases: manifest.cases,
        fingerprint: hash.finalize().to_hex().to_string(),
    };
    Ok(VerifiedPackage {
        input: PackageInput {
            name: manifest.package.name,
            version: manifest.package.version,
            description: manifest.package.description,
            tags: serde_json::to_value(manifest.package.tags)?,
            metadata: serde_json::to_value(manifest.package.metadata)?,
            abi,
            wasm,
        },
        files,
        summary,
        linked_manifest: manifest_bytes.filter(|_| links_manifest),
    })
}

/// Writes the already-prepared, canonical artifact without mutating its bytes.
/// No existing output is replaced, including when validation or writing fails.
#[cfg(test)]
pub(crate) fn write(
    path: &Path,
    input: PackageInput,
    files: Files,
    limits: PackageLimits,
) -> anyhow::Result<PackageSummary> {
    write_package(path, input, files, limits, None)
}

pub(crate) fn write_package(
    path: &Path,
    input: PackageInput,
    files: Files,
    limits: PackageLimits,
    stage: Option<(tempfile::TempDir, companions::Summary)>,
) -> anyhow::Result<PackageSummary> {
    limits.validate()?;
    ensure!(
        input.wasm.len() as u64 <= limits.wasm_bytes,
        "evaluator artifact exceeds byte limit"
    );
    let manifest = Manifest {
        cases: stage.as_ref().map(|(_, s)| s.clone()),
        format: if files.is_empty() {
            FORMAT
        } else {
            DOCUMENTED_FORMAT
        }
        .into(),
        package: Package {
            name: input.name,
            version: input.version,
            description: input.description,
            tags: serde_json::from_value(input.tags)?,
            metadata: serde_json::from_value(input.metadata)?,
        },
        artifact: Artifact {
            path: WASM.into(),
            blake3: blake3::hash(&input.wasm).to_hex().to_string(),
        },
        wit: Wit {
            package: input.abi.package,
            world: input.abi.world,
            interface: input.abi.interface,
            version: input.abi.version,
            contract_hash: input.abi.contract_hash,
        },
        files: files
            .iter()
            .map(|(path, bytes)| (path.clone(), blake3::hash(bytes).to_hex().to_string()))
            .collect(),
    };
    let manifest_bytes = toml::to_string_pretty(&manifest)?;
    ensure!(
        manifest_bytes.len() as u64 <= MAX_MANIFEST,
        "package manifest exceeds byte limit"
    );
    // Validate before creating an output file, including names and supported ABI.
    let verified = verify(manifest, input.wasm, files, limits, None)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut output = tempfile::NamedTempFile::new_in(parent)?;
    {
        let encoder = GzBuilder::new()
            .mtime(0)
            .write(output.as_file_mut(), Compression::default());
        let mut archive = tar::Builder::new(encoder);
        let required = [
            (MANIFEST, manifest_bytes.as_bytes()),
            (WASM, verified.input.wasm.as_slice()),
        ];
        for (name, bytes) in required.into_iter().chain(
            verified
                .files
                .iter()
                .map(|(name, bytes)| (name.as_str(), bytes.as_slice())),
        ) {
            let mut header = tar::Header::new_ustar();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_path(name)?;
            header.set_cksum();
            archive.append(&header, bytes)?;
        }
        archive.into_inner()?.finish()?.flush()?;
    }
    ensure!(
        output.as_file().metadata()?.len() <= limits.archive_bytes,
        "compressed archive exceeds byte limit"
    );
    output.as_file().sync_all()?;
    output.persist_noclobber(path).map_err(|e| e.error)?;
    if let Some((dir, _)) = stage {
        let _ = dir.keep();
    }
    Ok(verified.summary)
}

#[cfg(test)]
#[path = "evaluator_package/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "evaluator_package/companion_vectors.rs"]
mod companion_vectors;
