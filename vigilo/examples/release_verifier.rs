//! Repository tool for a trusted signing checkout. Paths are supplied only
//! by the publisher. This process receives no credentials or network client.
use std::{
    fs::File,
    io::Read,
    path::Path,
};

use anyhow::{
    Result,
    ensure,
};
use vigilo::{
    operations::evaluators::SignedOfficialManifest,
    publisher,
};

fn read(path: &str, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= limit, "oversized release input");
    Ok(bytes)
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let value = match args.as_slice() {
        [cmd, path] if cmd == "inspect" => publisher::inspect(Path::new(path))?,
        [cmd, path, index] if cmd == "replay" => {
            publisher::replay(Path::new(path), Path::new(index))?
        }
        [cmd, keys, body, sig] if cmd == "catalog" => publisher::catalog(
            &read(keys, 32768)?,
            SignedOfficialManifest {
                manifest: read(body, 4 << 20)?,
                signature: read(sig, 8192)?,
            },
        )?
        .into(),
        [cmd, keys, body, sig, manifest, target, objects] => {
            let keys = read(keys, 32768)?;
            let proof = SignedOfficialManifest {
                manifest: read(body, 4 << 20)?,
                signature: read(sig, 8192)?,
            };
            let manifest = read(manifest, 1 << 20)?;
            let objects = Path::new(objects);
            match cmd.as_str() {
                "record" => {
                    publisher::record(&keys, proof, &manifest, &read(target, 86 << 20)?, objects)?
                }
                "directory" => publisher::directory(&keys, proof, &manifest, target, objects)?,
                _ => anyhow::bail!("invalid proof purpose"),
            }
            .into()
        }
        _ => anyhow::bail!("invalid verifier arguments"),
    };
    serde_json::to_writer(std::io::stdout(), &value)?;
    Ok(())
}
