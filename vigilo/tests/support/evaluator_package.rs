//! Builds portable packages from the existing compiled Wasm fixture.

use anyhow::Result;
use serde_json::json;

pub fn fixture(name: &str, artifact: &str) -> Result<Vec<u8>> {
    package(name, artifact, &[])
}

pub fn package(name: &str, artifact: &str, files: &[(&str, &[u8])]) -> Result<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-wasip2/release")
        .join(artifact);
    archive(name, &path, files)
}

pub fn archive(name: &str, path: &std::path::Path, files: &[(&str, &[u8])]) -> Result<Vec<u8>> {
    let version = if name == "sentiment-basic-en" {
        "0.2.0"
    } else {
        "0.1.0"
    };
    archive_version(name, version, path, files)
}

pub fn archive_version(
    name: &str,
    release: &str,
    path: &std::path::Path,
    files: &[(&str, &[u8])],
) -> Result<Vec<u8>> {
    let wasm = component(name, release, path)?;
    let version = if files.is_empty() { 1 } else { 2 };
    let mut manifest = format!(
        "format='vigilo/evaluator-package/v{version}'\n[package]\nname='{name}'\nversion='{release}'\n[artifact]\npath='evaluator.wasm'\nblake3='{}'\n[wit]\npackage='vigilo:evaluator'\nworld='evaluator-world'\ninterface='evaluator'\nversion='1.0.0'\ncontract_hash='{}'\n",
        blake3::hash(&wasm).to_hex(),
        blake3::hash(include_bytes!("../../wit/evaluator/v1.0.0/evaluator.wit")).to_hex()
    );
    if !files.is_empty() {
        use std::fmt::Write;
        manifest.push_str("[files]\n");
        for (path, bytes) in files {
            writeln!(manifest, "'{path}'='{}'", blake3::hash(bytes).to_hex())?;
        }
    }
    pack(&manifest, &wasm, files)
}

pub fn pack(manifest: &str, wasm: &[u8], files: &[(&str, &[u8])]) -> Result<Vec<u8>> {
    let encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    let mut archive = tar::Builder::new(encoder);
    for (name, bytes) in [
        ("Vigilo.toml", manifest.as_bytes()),
        ("evaluator.wasm", wasm),
    ]
    .into_iter()
    .chain(files.iter().copied())
    {
        let mut header = tar::Header::new_ustar();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        archive.append_data(&mut header, name, bytes)?;
    }
    Ok(archive.into_inner()?.finish()?)
}

pub fn component(name: &str, release: &str, path: &std::path::Path) -> Result<Vec<u8>> {
    let mut wasm = std::fs::read(path)?;
    fn leb(mut n: usize) -> Vec<u8> {
        let mut b = Vec::new();
        loop {
            let mut v = (n & 127) as u8;
            n >>= 7;
            if n > 0 {
                v |= 128;
            }
            b.push(v);
            if n == 0 {
                return b;
            }
        }
    }
    let section = "vigilo.package";
    let mut custom = leb(section.len());
    custom.extend_from_slice(section.as_bytes());
    custom.extend_from_slice(
        json!({"name":name,"version":release})
            .to_string()
            .as_bytes(),
    );
    wasm.push(0);
    wasm.extend(leb(custom.len()));
    wasm.extend(custom);
    Ok(wasm)
}
