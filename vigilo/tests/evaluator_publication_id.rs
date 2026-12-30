//! Exercise the public publication ID and proof contracts against frozen offline vectors.
use std::{
    fs,
    process::Command,
};

use anyhow::Result;
use aws_lc_rs::{
    encoding::AsDer,
    signature::{
        KeyPair,
        ML_DSA_87,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
        UnparsedPublicKey,
    },
};
use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use serde_json::Value;
use vigilo::operations::evaluators::{
    EvaluatorId,
    PublicationEvidence,
    PublicationId,
    PublisherSignature,
    VerifiedPublication,
};

const VECTORS: &str = include_str!("../fixtures/examples/evaluator-publication-id/vectors.json");

#[path = "evaluator_publication_id/mutations.rs"]
mod mutations;
#[path = "evaluator_publication_id/proofs.rs"]
mod proofs;
#[path = "evaluator_publication_id/reproducibility.rs"]
mod reproducibility;
#[path = "evaluator_publication_id/vectors.rs"]
mod vectors;

const WASM: &[u8] = b"\0asm\x0d\0\x01\0";
fn archive(manifest: &str, wasm: &[u8], reverse: bool) -> Result<Vec<u8>> {
    let mut tar = tar::Builder::new(flate2::write::GzEncoder::new(
        Vec::new(),
        flate2::Compression::default(),
    ));

    let mut files = [
        ("Vigilo.toml", manifest.as_bytes()),
        ("evaluator.wasm", wasm),
    ];
    if reverse {
        files.reverse();
    }
    for (path, bytes) in files {
        let mut header = tar::Header::new_ustar();
        header.set_size(bytes.len() as u64);
        header.set_cksum();
        tar.append_data(&mut header, path, bytes)?;
    }
    Ok(tar.into_inner()?.finish()?)
}

fn verify(path: &std::path::Path, bytes: &[u8]) -> Result<PublicationId> {
    fs::write(path, bytes)?;
    let summary = vigilo::operations::evaluators::verify_local_package(
        path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
    )?;
    assert!(summary.get("fingerprint").is_none());
    Ok(serde_json::from_value(summary["publication_id"].clone())?)
}
