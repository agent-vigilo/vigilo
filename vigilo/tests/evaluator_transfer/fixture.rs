//! Two signed packages with different publication IDs. The second contains
//! two collections sharing one asset. No installed evaluator or export used.
use std::{
    io::Write,
    path::PathBuf,
};

use vigilo::operations::evaluators::{
    EvaluatorId,
    VerifiedPublication,
};

use super::*;

const MANIFEST: &str = include_str!("../../fixtures/examples/evaluator-companions/Vigilo.toml");
const INDEX: &[u8] = include_bytes!("../../fixtures/examples/evaluator-companions/inventory.jsonl");
const WASM: &[u8] = b"\0asm\x0d\0\x01\0";

pub(super) fn digest(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_string()
}

fn companions(root: &Path) -> Result<Value> {
    let volumes = root.join("volumes");
    fs::create_dir_all(&volumes)?;
    fs::write(root.join("inventory.jsonl"), INDEX)?;
    let pins: Value = serde_json::from_slice(INDEX.split(|b| *b == b'\n').nth(1).unwrap())?;
    let bodies: [&[u8]; 3] = [
        include_bytes!("../../fixtures/examples/evaluator-companions/left.jsonl"),
        include_bytes!("../../fixtures/examples/evaluator-companions/right.jsonl"),
        &[0, 1, 255, 10],
    ];
    for (i, bytes) in bodies.into_iter().enumerate() {
        let mut tar = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_ustar();
        header.set_entry_type(tar::EntryType::Regular);
        header.set_mode(0o644);
        header.set_size(bytes.len() as u64);
        header.set_path("m00000000")?;
        header.set_cksum();
        tar.append(&header, bytes)?;
        let raw = tar.into_inner()?;
        let (wire, ext) = if i < 2 {
            let mut out = flate2::GzBuilder::new()
                .mtime(0)
                .operating_system(255)
                .write(Vec::new(), flate2::Compression::new(6));
            out.write_all(&raw)?;
            (out.finish()?, "tar.gz")
        } else {
            (raw, "tar")
        };
        assert_eq!(digest(&wire), pins[i]["blake3"]);
        fs::write(volumes.join(format!("{}.{}", digest(&wire), ext)), wire)?;
    }
    let root = INDEX.split_inclusive(|b| *b == b'\n').next().unwrap();
    Ok(
        json!({"inventory_bytes":INDEX.len(),"inventory_blake3":digest(INDEX),
               "root_bytes":root.len(),"root_blake3":digest(root)}),
    )
}

pub(super) struct Bundle {
    pub root: tempfile::TempDir,
    pub signer: publisher::Signer,
    pub inventory: Value,
}
impl Bundle {
    pub fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let signer = publisher::Signer::generate("fixture")?;
        let mut bundle = Self {
            root,
            signer,
            inventory: json!({"format":"vigilo/evaluator-transfer/v1","publications":[]}),
        };
        bundle.append("basic", false)?;
        bundle.append("sample", true)?;
        assert_ne!(
            bundle.entries()[0]["publication_id"],
            bundle.entries()[1]["publication_id"]
        );
        Ok(bundle)
    }

    pub fn append(&mut self, name: &str, with_cases: bool) -> Result<()> {
        let dir = self.path(&format!("{:03}", self.entries().len()));
        fs::create_dir(&dir)?;
        let (manifest, cases) = if with_cases {
            (MANIFEST, companions(&dir.join("package.tar.gz.cases"))?)
        } else {
            (MANIFEST.split_once("[cases]").unwrap().0, Value::Null)
        };
        let manifest = manifest.replace("name = \"sample\"", &format!("name = \"{name}\""));
        let bytes = package::pack(&manifest, WASM, &[])?;
        let path = dir.join("package.tar.gz");
        fs::write(&path, &bytes)?;
        let summary = verify_local_package(
            &path,
            Default::default(),
            Default::default(),
            Default::default(),
            None,
        )?;
        let reference = format!("fixture/{name}:1.0.0");
        let hash = blake3::hash(&bytes);
        let sig = self
            .signer
            .detached(&EvaluatorId::parse(&reference)?, hash.as_bytes())?;
        let proof = VerifiedPublication::verify_publisher(
            &reference,
            hash.as_bytes(),
            self.signer.public_pem(),
            &sig,
        )?;
        self.inventory["publications"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "evaluator_ref":reference, "publication_id":summary["publication_id"],
                "archive_bytes":bytes.len(),"archive_blake3":hash.to_string(),
                "publication_evidence":proof.evidence(),"cases":cases
            }));
        Ok(())
    }
    pub fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }
    pub fn entries(&self) -> &[Value] {
        self.inventory["publications"].as_array().unwrap()
    }
    pub fn write(&self, value: &Value) -> Result<String> {
        self.write_bytes(&serde_json::to_vec(value)?)
    }
    pub fn write_bytes(&self, bytes: &[u8]) -> Result<String> {
        fs::write(self.path("inventory.json"), bytes)?;
        Ok(digest(bytes))
    }
    pub fn verify(&self, expected: &str) -> Result<Vec<VerifiedTransferEntry>> {
        super::verify(self.root.path(), expected, self.signer.public_pem())
    }
}
