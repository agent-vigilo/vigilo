//! Portable case companions. Resolve declared sources under one capability,
//! validate case identities, then commit a paged inventory into the scorer.
//! Import replays the deterministic packing recipe against verified local bytes.
//! No archive path becomes a filesystem path and no registry state is changed.
mod inventory;
mod limits;
mod pack;
pub(crate) mod selection;
mod verify;
mod volume;

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fs::{
        self,
        File,
    },
    io::{
        BufReader,
        Read,
        Seek,
        Write,
    },
    path::{
        Path,
        PathBuf,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use inventory::{
    Asset,
    Fragment,
    SourceFile,
    Tables,
    Volume,
};
pub use limits::{
    CompanionLimits,
    TransferLimits,
};
use limits::{
    MIB,
    framed,
    text_bound,
};
use serde::{
    Deserialize,
    Serialize,
};

use crate::{
    contracts::case_storage::{
        assets::{
            self,
            AssetLimits,
            Fingerprint,
        },
        strict_json,
        validate_digest,
        validate_source_path,
    },
    dataset_ingestion::{
        input::{
            self,
            SuiteValidation,
        },
        sources::{
            Opener,
            Root,
        },
    },
    evaluator_package::{
        self,
        PackageLimits,
        companions::*,
        decode,
    },
};

const FORMAT: &str = "vigilo/evaluator-cases/v1";

/// Hash the exact bytes consumed by the archive decoder or tar writer.
struct DigestReader<R> {
    source: R,
    digest: blake3::Hasher,
}
impl<R: Read> DigestReader<R> {
    fn new(source: R) -> Self {
        Self {
            source,
            digest: blake3::Hasher::new(),
        }
    }
}
impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.source.read(buf)?;
        self.digest.update(&buf[..n]);
        Ok(n)
    }
}

fn hash(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

/// Reserve every declared case file before reading assets, including files in
/// unselected collections. Only authored sources reserve the local fixture tree.
pub(crate) struct CollectionPaths<'a> {
    reserved: BTreeSet<&'a str>,
    docs: &'a evaluator_package::Files,
    from_source: bool,
}

impl<'a> CollectionPaths<'a> {
    pub(crate) fn source(
        decl: &'a Declarations,
        docs: &'a evaluator_package::Files,
    ) -> Result<Self> {
        Self::new(decl, docs, true)
    }

    fn new(
        decl: &'a Declarations,
        docs: &'a evaluator_package::Files,
        from_source: bool,
    ) -> Result<Self> {
        ensure!(
            (1..=64).contains(&decl.collections.len()),
            "expected 1..=64 collections"
        );
        let mut names = BTreeSet::new();
        let mut reserved = BTreeSet::new();
        for c in &decl.collections {
            collection(&c.name, c.description.as_deref())?;
            ensure!(
                names.insert(&c.name) && !c.files.is_empty(),
                "duplicate or empty collection"
            );
            for path in &c.files {
                validate_path(path, docs)?;
                if from_source {
                    evaluator_package::assets::check_source_path(path)?;
                }
                ensure!(
                    reserved.insert(path.as_str()) && reserved.len() <= 4096,
                    "duplicate or excessive case files"
                );
            }
        }
        Ok(Self {
            reserved,
            docs,
            from_source,
        })
    }

    pub(crate) fn asset(&self, path: &str) -> Result<()> {
        validate_path(path, self.docs)?;
        if self.from_source {
            evaluator_package::assets::check_source_path(path)?;
        }
        ensure!(!self.reserved.contains(path), "asset overlaps case file");
        Ok(())
    }
}

/// Bound the distinct task vocabulary across the entire selected suite.
pub(crate) fn record_task(tasks: &mut BTreeSet<String>, task: &str) -> Result<()> {
    if !tasks.contains(task) {
        ensure!(
            tasks.len() < MAX_TASK_TYPES,
            "more than {MAX_TASK_TYPES} task types"
        );
        tasks.insert(task.to_owned());
    }
    Ok(())
}

fn validate_path(path: &str, docs: &evaluator_package::Files) -> Result<()> {
    validate_source_path(path)?;
    ensure!(
        !path.contains(['#', '"', '<', '>', '|'])
            && !matches!(
                path,
                evaluator_package::MANIFEST | evaluator_package::WASM | "README.md"
            )
            && !docs.contains_key(path),
        "reserved or conflicting case path"
    );
    Ok(())
}

pub(crate) fn sidecar(path: &Path) -> Result<PathBuf> {
    let mut name = path
        .file_name()
        .context("missing evaluator archive name")?
        .to_owned();
    name.push(".cases");
    Ok(path.with_file_name(name))
}

pub(crate) fn require_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => anyhow::bail!(
            "output already exists or undeclared companion: {}",
            path.display()
        ),
    }
}

pub(crate) fn check_destination(output: &Path) -> Result<()> {
    require_absent(output)?;
    require_absent(&sidecar(output)?)
}

/// Create a sibling directory exclusively. The archive is the final commit
/// marker. On error only remove the directory this invocation created.
pub(crate) fn stage(
    source: &Path,
    output: &Path,
    decl: Declarations,
    docs: &evaluator_package::Files,
    limits: CompanionLimits,
    assets: AssetLimits,
) -> Result<(tempfile::TempDir, Summary)> {
    limits.validate(assets)?;
    let dest = sidecar(output)?;
    let dir = tempfile::Builder::new()
        .prefix(dest.file_name().unwrap())
        .rand_bytes(0)
        .tempdir_in(dest.parent().unwrap())
        .context("create new .cases directory")?;
    fs::create_dir(dir.path().join("volumes"))?;
    let opener = Opener::new(Root::Manifest, &source.join(evaluator_package::MANIFEST))?;
    let summary = pack::build(
        opener,
        &decl,
        docs,
        limits,
        assets,
        pack::Output::Directory(dir.path()),
    )?;
    Ok((dir, summary))
}
/// Caller-pinned publisher key for offline checks. Registry authorization
/// and revocation are checked separately at publication.
pub struct LocalSignature<'a> {
    pub namespace: &'a str,
    pub public_key_pem: &'a [u8],
    pub signature: &'a [u8],
}

/// Verify local files on a blocking thread. When supplied, the signature
/// must authenticate the exact archive before opening its sibling directory.
/// With no signature this checks content consistency only.
pub fn verify_local_package(
    path: &Path,
    limits: PackageLimits,
    companions: CompanionLimits,
    assets: crate::operations::datasets::AssetLimits,
    proof: Option<LocalSignature<'_>>,
) -> anyhow::Result<serde_json::Value> {
    verify_with_index(path, limits, companions, assets, proof, None)
}

/// Generate the public ordinal index only from a fully replayed package.
pub(crate) fn verify_with_index(
    path: &Path,
    limits: PackageLimits,
    companions: CompanionLimits,
    assets: AssetLimits,
    proof: Option<LocalSignature<'_>>,
    index: Option<&Path>,
) -> anyhow::Result<serde_json::Value> {
    use aws_lc_rs::signature::{
        ML_DSA_87,
        UnparsedPublicKey,
    };

    use crate::operations::evaluators::{
        EvaluatorId,
        PublisherSignature,
        publisher_trust,
    };
    limits.validate()?;
    companions.validate(assets)?;
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "expected a regular archive"
    );
    let mut reader = DigestReader::new(File::open(path)?);
    let package = decode(&mut reader, limits)?;
    let digest = reader.digest.finalize();
    let mut result = serde_json::to_value(&package.summary)?;
    result["archive_blake3"] = digest.to_hex().to_string().into();
    result["signature_verified"] = proof.is_some().into();
    if let Some(proof) = proof {
        let key = publisher_trust::public_key(proof.public_key_pem)?;
        let id = EvaluatorId::parse(&format!(
            "{}/{}:{}",
            proof.namespace, package.input.name, package.input.version
        ))?;
        let payload = PublisherSignature::signing_payload(&id, digest.as_bytes());
        UnparsedPublicKey::new(&ML_DSA_87, key)
            .verify(&payload, proof.signature)
            .map_err(|_| anyhow::anyhow!("publisher signature verification failed"))?;
    }
    drop(package.input);
    let dir = sidecar(path)?;
    if let Some(summary) = &package.summary.cases {
        if let Some(output) = index {
            use std::io::BufRead;
            let verified =
                VerifiedSuite::prepare(&dir, summary, &package.files, companions, assets)?;
            let tmp = tempfile::NamedTempFile::new_in(
                output.parent().context("missing index directory")?,
            )?;
            let mut out = std::io::BufWriter::new(tmp.as_file());
            for row in BufReader::new(verified.index).lines() {
                let (id, task): (uuid::Uuid, String) = serde_json::from_str(&row?)?;
                let i = summary
                    .task_types
                    .binary_search(&task)
                    .map_err(|_| anyhow::anyhow!("unknown case task"))?;
                out.write_all(id.as_bytes())?;
                out.write_all(&[u8::try_from(i)?])?;
            }
            out.flush()?;
            drop(out);
            tmp.persist_noclobber(output)?;
            result["objects"]=serde_json::Value::Array(verified.members.iter().map(|m|serde_json::json!({"bytes":m.bytes,"blake3":m.digest.to_hex().to_string(),"name":m.name})).collect());
        } else {
            verify::check(&dir, summary, &package.files, companions, assets, None)?;
        }
    } else {
        ensure!(index.is_none(), "no collections to index");
        require_absent(&dir)?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests;

/// Only local publication retains an index. The caller cannot choose registry
/// keys or inject receipts. Reopened files are checked again before upload.
pub(crate) struct VerifiedSuite {
    pub summary: Summary,
    pub members: Vec<Member>,
    pub index: File,
    root: std::sync::Mutex<Opener>,
}
pub(crate) struct Member {
    pub name: String,
    pub bytes: u64,
    pub digest: blake3::Hash,
}
impl VerifiedSuite {
    pub fn open(&self, ordinal: usize) -> Result<Box<dyn Read + Send>> {
        let member = self
            .members
            .get(ordinal)
            .context("missing companion member")?;
        self.root
            .lock()
            .map_err(|_| anyhow::anyhow!("companion root unavailable"))?
            .read(&member.name, false)
    }
    pub fn prepare(
        dir: &Path,
        summary: &Summary,
        docs: &evaluator_package::Files,
        limits: CompanionLimits,
        assets: AssetLimits,
    ) -> Result<Self> {
        let mut index = std::io::BufWriter::new(tempfile::tempfile()?);
        let members = verify::check(dir, summary, docs, limits, assets, Some(&mut index))?;
        index.rewind()?;
        let root = Opener::new(Root::Manifest, &dir.join("inventory.jsonl"))?;
        Ok(Self {
            summary: summary.clone(),
            members,
            index: index.into_inner().map_err(|e| e.into_error())?,
            root: std::sync::Mutex::new(root),
        })
    }
}
