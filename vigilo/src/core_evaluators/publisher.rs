//! Offline checks for the signing checkout. Only the release verifier enables
//! this adapter. Trust is caller-owned and never grants registry authority.
//! Package inspection covers the archive alone. Replay the separate companion
//! set before signing any index or inventory commitments.

use std::{
    fs,
    path::Path,
};

use anyhow::{
    Result,
    ensure,
};
use serde_json::Value;

use super::{
    SignedOfficialManifest,
    directory::Snapshot,
    record::VerifiedRecord,
    signing::Trust,
};
use crate::{
    evaluator_companions::{
        DigestReader,
        verify_with_index,
    },
    evaluator_package,
};

/// Derive all archive facts from one bounded decode without executing Wasm.
pub fn inspect(path: &Path) -> Result<Value> {
    let metadata = fs::symlink_metadata(path)?;
    ensure!(metadata.is_file(), "expected regular archive");
    let mut reader = DigestReader::new(fs::File::open(path)?);
    let package = evaluator_package::decode(&mut reader, Default::default())?;
    let mut result = serde_json::to_value(&package.summary)?;
    result["archive_blake3"] = reader.digest.finalize().to_hex().to_string().into();
    result["archive_bytes"] = metadata.len().into();
    result["artifact_bytes"] = package.input.wasm.len().into();
    Ok(result)
}

/// Regenerate the ordinal index in a private workspace using the portable verifier.
pub fn replay(path: &Path, index: &Path) -> Result<Value> {
    verify_with_index(
        path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
        Some(index),
    )
}

/// Authenticate the original release against independently supplied public keys.
pub fn record(
    keys: &[u8],
    proof: SignedOfficialManifest,
    manifest: &[u8],
    archive: &[u8],
    objects: &Path,
) -> Result<String> {
    let record = VerifiedRecord::authenticate(&Trust::from_pem(keys)?, proof)?;
    let package = evaluator_package::decode(archive, Default::default())?;
    record.verify_package(&package, archive.len() as u64, blake3::hash(archive))?;
    let payload = record.payload(manifest)?;
    payload.archive(archive)?;
    record.verify_pages(&payload, |pin| {
        evaluator_package::read_file(&objects.join(&pin.blake3), pin.bytes)
    })?;
    Ok(record.signer().to_string())
}

/// Verify discovery independently of publisher authority, including all name pages.
pub fn directory(
    keys: &[u8],
    proof: SignedOfficialManifest,
    manifest: &[u8],
    pin: &str,
    objects: &Path,
) -> Result<String> {
    let root = Snapshot::authenticate(&Trust::from_pem(keys)?, proof)?;
    root.check_pin(pin, manifest)?;
    root.verify_pages(|pin| {
        evaluator_package::read_file(&objects.join(&pin.blake3), pin.bytes)
            .map_err(|e| anyhow::anyhow!("missing history page: {e}"))
    })?;
    Ok(root.signer().to_string())
}

/// Verify the exact historical catalog before using its entries as seed evidence.
pub fn catalog(keys: &[u8], proof: SignedOfficialManifest) -> Result<String> {
    let catalog = super::Catalog::authenticate_body(
        &Trust::from_pem(keys)?,
        proof.manifest,
        proof.signature,
        None,
        u64::MAX,
    )?;
    Ok(catalog
        .signed
        .ok_or_else(|| anyhow::anyhow!("missing catalog signature"))?
        .signer_id())
}
