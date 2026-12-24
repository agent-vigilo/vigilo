//! Asset inputs for the run-creation driver. Generate the same small files as
//! the publication diagnostic, then check bindings and stored packs outside
//! the measured region. Reservation counts are observations, never budgets.
use std::{
    fs,
    path::Path,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use postgres::Client;
use serde_json::{
    Value,
    json,
};
use uuid::Uuid;

use super::{
    Fixture,
    History,
};
use crate::perf::{
    fixture::stable_uuid,
    storage::Reader,
};

const BYTES: usize = 1024;
const FIELDS: [(&str, &str); 3] = [
    ("context", "source"),
    ("expected", "reference"),
    ("context", "data"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::perf) enum Layout {
    Text,
    Shared(usize),
    Distinct(usize),
}

pub(in crate::perf) struct Publication {
    id: Uuid,
    files: Option<Fixture>,
}

impl Layout {
    pub(in crate::perf) fn parse(kind: &str, width: &str) -> Result<Self> {
        match (kind, width) {
            ("text", "0") => Ok(Self::Text),
            ("shared", "2" | "3") => Ok(Self::Shared(width.parse()?)),
            ("distinct", "2" | "3") => Ok(Self::Distinct(width.parse()?)),
            _ => anyhow::bail!("unsupported creation asset layout"),
        }
    }

    pub(in crate::perf) fn prepare(
        self,
        dir: &Path,
        namespace: &str,
        dataset: &mut Value,
    ) -> Result<Publication> {
        let id = stable_uuid(namespace);
        dataset["dataset_id"] = json!(id);
        let width = match self {
            Self::Text => return Ok(Publication { id, files: None }),
            Self::Shared(w) | Self::Distinct(w) => w,
        };
        let cases = dataset["cases"].as_array_mut().context("missing cases")?;
        ensure!(
            !cases.is_empty() && cases.len() <= 10000 && (2..=3).contains(&width),
            "invalid asset fixture dimensions"
        );
        let mut files = Fixture::new(
            cases.len() * width,
            BYTES,
            width,
            matches!(self, Self::Shared(_)),
        );
        files.id = id;
        fs::create_dir_all(dir)?;
        let mut body = [0u8; BYTES];
        for index in 0..if files.shared { width } else { files.paths } {
            body[..8].copy_from_slice(&(index as u64).to_le_bytes());
            files.digests.push(blake3::hash(&body).to_hex().to_string());
            fs::write(dir.join(format!("f{index}")), body)?;
        }
        for (ordinal, case) in cases.iter_mut().enumerate() {
            for (pos, (role, name)) in FIELDS.iter().take(width).enumerate() {
                let index = files.slot(ordinal * width + pos);
                case["assets"][role][name] =
                    json!({"path":format!("f{index}"),"media_type":"application/octet-stream"});
            }
        }
        Ok(Publication {
            id,
            files: Some(files),
        })
    }
}

impl Publication {
    pub(in crate::perf) fn record(&self, record: &Value) -> Result<()> {
        let Some(files) = &self.files else {
            ensure!(
                record["source"].get("assets").is_none()
                    && record["bindings"].as_array().is_none_or(Vec::is_empty),
                "unexpected assets"
            );
            return Ok(());
        };
        let ordinal = record["case_ordinal"].as_u64().context("missing ordinal")? as usize;
        let bindings = record["bindings"]
            .as_array()
            .context("missing asset bindings")?;
        ensure!(
            ordinal < files.count() && bindings.len() == files.width,
            "wrong asset membership"
        );
        for (pos, (role, name)) in FIELDS.iter().take(files.width).enumerate() {
            let index = files.slot(ordinal * files.width + pos);
            let declaration = &record["source"]["assets"][role][name];
            let binding = bindings
                .iter()
                .find(|b| b["role"] == *role && b["name"] == *name)
                .context("missing fixture binding")?;
            ensure!(
                declaration["path"] == format!("f{index}")
                    && declaration["media_type"] == "application/octet-stream"
                    && binding["media_type"] == declaration["media_type"]
                    && binding["file"]["byte_length"] == BYTES
                    && binding["file"]["blake3"] == files.digests[index],
                "incorrect asset binding at case {ordinal}"
            );
        }
        Ok(())
    }

    pub(in crate::perf) fn audit(
        &self,
        db: &mut Client,
        reader: &Reader,
        run: &str,
    ) -> Result<Value> {
        let row = db.query_one(
            "SELECT c.id::text, c.asset_root IS NOT NULL FROM dataset_catalog c
             JOIN run_plans p ON p.dataset_upload_id=c.id JOIN runs r ON r.id=p.run_id
             WHERE p.run_id=$1::text::uuid AND r.dataset_id=$2::text::uuid",
            &[&run, &self.id.to_string()],
        )?;
        ensure!(
            row.get::<_, bool>(1) == self.files.is_some(),
            "asset root presence mismatch"
        );
        let Some(files) = &self.files else {
            return Ok(json!({"unique":0,"new_packs":0,"pages":0,"reservations":0}));
        };
        let upload: String = row.get(0);
        let stats = History::default().catalog(db, reader, files, &upload, "fresh", None)?;
        ensure!(stats["revision"] == 1, "unexpected asset history");
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn distinct_and_shared_files_have_exact_bindings() -> Result<()> {
        let dir = tempfile::tempdir()?;
        for (kind, width, count) in [("shared", "2", 2), ("distinct", "3", 6)] {
            let mut dataset = json!({"cases":[{},{}]});
            let p = Layout::parse(kind, width)?.prepare(dir.path(), "sample", &mut dataset)?;
            let f = p.files.as_ref().unwrap();
            assert_eq!(f.distinct().len(), count);
            let mut record = json!({"case_ordinal":1,"source":dataset["cases"][1],"bindings":[]});
            for (pos, (role, name)) in FIELDS.iter().take(f.width).enumerate() {
                let i = if f.shared { pos } else { f.width + pos };
                let data = fs::read(dir.path().join(format!("f{i}")))?;
                record["bindings"].as_array_mut().unwrap().push(json!({"role":role,"name":name,"media_type":"application/octet-stream","file":{"byte_length":data.len(),"blake3":blake3::hash(&data).to_hex().to_string()}}));
            }
            p.record(&record)?;
            record["bindings"][0]["file"]["blake3"] = json!("changed");
            assert!(p.record(&record).is_err());
        }
        Ok(())
    }
}
