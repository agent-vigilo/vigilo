//! Disposable in-memory signers for repository-owned evaluator fixtures.

use std::{
    fs::File,
    io::Read,
    path::Path,
};

use anyhow::{
    Result,
    anyhow,
};
use aws_lc_rs::{
    digest,
    encoding::AsDer,
    signature::{
        KeyPair as _,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
    },
};

pub(crate) struct Signer {
    key: PqdsaKeyPair,
    pub(crate) public_der: Vec<u8>,
}

impl Signer {
    pub(crate) fn generate() -> Result<Self> {
        let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING)
            .map_err(|_| anyhow!("generate disposable evaluator signer"))?;
        let public_der = key
            .public_key()
            .as_der()
            .map_err(|_| anyhow!("encode disposable evaluator public key"))?
            .as_ref()
            .to_vec();
        Ok(Self { key, public_der })
    }

    /// Sign the normal evaluator publication statement over the exact archive.
    pub(crate) fn sign(&self, evaluator: &str, archive: &Path) -> Result<Vec<u8>> {
        let mut digest = digest::Context::new(&digest::SHA384);
        let mut file = File::open(archive)?;
        let mut buffer = [0; 32 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
        }
        let digest = hex(digest.finish().as_ref());
        let payload = format!("vigilo/evaluator-publication/v1\n{evaluator}\n{digest}\n");
        let mut bytes = vec![0; 4627];
        let length = self
            .key
            .sign(payload.as_bytes(), &mut bytes)
            .map_err(|_| anyhow!("sign evaluator archive"))?;
        bytes.truncate(length);
        Ok(bytes)
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(encoded, "{byte:02x}").expect("write to a string");
    }
    encoded
}
