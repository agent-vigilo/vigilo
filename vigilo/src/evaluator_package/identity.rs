//! Canonical publication identity for a validated package. Stream the typed
//! manifest before converting metadata to JSON. Archive framing, registry
//! ownership and signatures belong to separate verification boundaries.

use anyhow::Result;

use super::Manifest;
use crate::contracts::evaluator_publication::{
    PublicationId,
    digest,
};

pub(super) fn compute(manifest: &Manifest) -> Result<PublicationId> {
    let mut hash = blake3::Hasher::new_derive_key("vigilo evaluator package fingerprint v1");
    encode(manifest, |part| {
        hash.update(part);
    })?;
    Ok(PublicationId::from_content(hash.finalize()))
}

pub(super) fn encode(m: &Manifest, write: impl FnMut(&[u8])) -> Result<()> {
    let mut out = Frame(write);
    out.byte(1);
    out.text(&m.format)?;
    let p = &m.package;
    out.text(&p.name)?;
    out.text(&p.version)?;
    out.optional(p.description.as_deref())?;
    out.strings(&p.tags)?;
    out.table(&p.metadata)?;
    out.text(&m.artifact.path)?;
    out.digest(&m.artifact.blake3)?;
    let w = &m.wit;
    for s in [&w.package, &w.world, &w.interface, &w.version] {
        out.text(s)?;
    }
    out.digest(&w.contract_hash)?;
    out.count(m.files.len())?;
    for (path, hash) in &m.files {
        out.text(path)?;
        out.digest(hash)?;
    }
    out.byte(u8::from(m.cases.is_some()));
    if let Some(c) = &m.cases {
        (out.0)(&c.inventory_bytes.to_be_bytes());
        out.digest(&c.inventory_blake3)?;
        (out.0)(&c.root_bytes.to_be_bytes());
        out.digest(&c.root_blake3)?;
        out.strings(&c.task_types)?;
        out.count(c.collections.len())?;
        for collection in &c.collections {
            out.text(&collection.name)?;
            out.optional(collection.description.as_deref())?;
            out.count(collection.file_count)?;
            (out.0)(&u32::try_from(collection.case_count)?.to_be_bytes());
            out.count(collection.tasks.len())?;
            for &task in &collection.tasks {
                out.count(task)?;
            }
        }
    }
    Ok(())
}

struct Frame<F>(F);
impl<F: FnMut(&[u8])> Frame<F> {
    fn byte(&mut self, b: u8) {
        (self.0)(&[b]);
    }
    fn count(&mut self, n: usize) -> Result<()> {
        (self.0)(&u32::try_from(n)?.to_be_bytes());
        Ok(())
    }
    fn text(&mut self, s: &str) -> Result<()> {
        self.count(s.len())?;
        (self.0)(s.as_bytes());
        Ok(())
    }
    fn optional(&mut self, s: Option<&str>) -> Result<()> {
        self.byte(u8::from(s.is_some()));
        if let Some(s) = s {
            self.text(s)?;
        }
        Ok(())
    }
    fn strings(&mut self, list: &[String]) -> Result<()> {
        self.count(list.len())?;
        for s in list {
            self.text(s)?;
        }
        Ok(())
    }
    fn digest(&mut self, s: &str) -> Result<()> {
        (self.0)(digest(s)?.as_bytes());
        Ok(())
    }
    fn table(&mut self, table: &toml::Table) -> Result<()> {
        self.count(table.len())?;
        // TOML may use insertion order depending on Cargo feature unification.
        let mut entries: Vec<_> = table.iter().collect();
        entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (key, v) in entries {
            self.text(key)?;
            self.value(v)?;
        }
        Ok(())
    }
    fn value(&mut self, v: &toml::Value) -> Result<()> {
        use toml::Value::*;
        match v {
            String(s) => {
                self.byte(1);
                self.text(s)?;
            }
            Boolean(b) => {
                self.byte(2);
                self.byte(u8::from(*b));
            }
            Integer(i) => {
                self.byte(3);
                (self.0)(&i.to_be_bytes());
            }
            Float(x) => {
                self.byte(4);
                let bits = if x.is_nan() {
                    0x7ff8000000000000
                } else {
                    x.to_bits()
                };
                (self.0)(&bits.to_be_bytes());
            }
            Array(a) => {
                self.byte(5);
                self.count(a.len())?;
                for v in a {
                    self.value(v)?;
                }
            }
            Table(t) => {
                self.byte(6);
                self.table(t)?;
            }
            Datetime(dt) => {
                self.byte(match (dt.date, dt.time, dt.offset) {
                    (Some(_), None, None) => 7,
                    (None, Some(_), None) => 8,
                    (Some(_), Some(_), None) => 9,
                    (Some(_), Some(_), Some(_)) => 10,
                    _ => anyhow::bail!("invalid metadata date or time"),
                });
                if let Some(d) = dt.date {
                    (self.0)(&d.year.to_be_bytes());
                    self.byte(d.month);
                    self.byte(d.day);
                }
                if let Some(t) = dt.time {
                    self.byte(t.hour);
                    self.byte(t.minute);
                    self.byte(t.second.unwrap_or_default());
                    (self.0)(&t.nanosecond.unwrap_or_default().to_be_bytes());
                }
                if let Some(offset) = dt.offset {
                    use toml::value::Offset;
                    let minutes = match offset {
                        Offset::Z => 0,
                        Offset::Custom { minutes } => minutes,
                    };
                    (self.0)(&minutes.to_be_bytes());
                }
            }
        }
        Ok(())
    }
}
