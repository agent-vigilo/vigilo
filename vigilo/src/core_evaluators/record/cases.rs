//! A group is one independently verifiable, canonical descriptor page.
//! Verify the signed sequence before using any page, then reconcile the
//! selected members with their OCI layer and the portable suite summary.
use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::{
    Pin,
    oci::Payload,
};
use crate::{
    core_evaluators::companions::{
        ROWS,
        WIDTH,
    },
    evaluator_package::companions::Summary,
};

/// Portable summaries allow nullable descriptions. Signed JSON only allows
/// omission. Check presence separately without changing the package decoder.
fn signed_summary<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Summary, D::Error> {
    use serde::de::Error;
    #[derive(Deserialize)]
    struct Collections {
        #[serde(rename = "collections", deserialize_with = "super::bounded::<_,_,64>")]
        _collections: Vec<Description>,
        #[serde(rename = "task_types", deserialize_with = "super::bounded::<_,_,64>")]
        _tasks: Vec<serde::de::IgnoredAny>,
    }
    #[derive(Deserialize)]
    struct Description {
        #[serde(default, rename = "description", deserialize_with = "super::present")]
        _description: Option<String>,
        #[serde(rename = "tasks", deserialize_with = "super::bounded::<_,_,64>")]
        _tasks: Vec<serde::de::IgnoredAny>,
    }
    let raw = <&serde_json::value::RawValue>::deserialize(d)?;
    serde_json::from_str::<Collections>(raw.get()).map_err(D::Error::custom)?;
    serde_json::from_str(raw.get()).map_err(D::Error::custom)
}

const GROUP: usize = 256;
const MAX_PAGE: u64 = 4 << 20;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cases {
    #[serde(deserialize_with = "signed_summary")]
    pub summary: Summary,
    // 8,192 volumes plus inventory need at most 33 groups. The i32
    // case ceiling permits 128 further groups of binary index pages.
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,161>")]
    pub groups: Vec<Group>,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Objects,
    Index,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Group {
    kind: Kind,
    first: usize,
    count: usize,
    pub page: Pin,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Page {
    first: usize,
    format: String,
    kind: Kind,
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,256>")]
    members: Vec<Pin>,
}

impl Cases {
    pub(super) fn position(&self, index: bool, ordinal: usize) -> Result<(usize, usize)> {
        let (start, kind) = if index {
            (
                self.groups.partition_point(|g| g.kind == Kind::Objects),
                Kind::Index,
            )
        } else {
            (0, Kind::Objects)
        };
        let group = start + ordinal / GROUP;
        let offset = ordinal % GROUP;
        ensure!(
            self.groups
                .get(group)
                .is_some_and(|g| g.kind == kind && offset < g.count),
            "unknown official case member"
        );
        Ok((group, offset))
    }
    fn rows(&self) -> usize {
        self.summary
            .collections
            .iter()
            .map(|c| c.case_count as usize)
            .sum()
    }

    pub fn validate(&self) -> Result<()> {
        self.summary.validate(1 << 30)?;
        let split = self.groups.partition_point(|g| g.kind == Kind::Objects);
        let (objects, index) = self.groups.split_at(split);
        for (kind, groups) in [(Kind::Objects, objects), (Kind::Index, index)] {
            let mut next = 0;
            for (i, g) in groups.iter().enumerate() {
                ensure!(
                    g.kind == kind
                        && g.first == next
                        && (1..=GROUP).contains(&g.count)
                        && (i + 1 == groups.len() || g.count == GROUP),
                    "invalid descriptor group sequence"
                );
                g.page.validate(MAX_PAGE)?;
                next += g.count;
            }
            match kind {
                Kind::Objects => {
                    ensure!((2..=8193).contains(&next), "invalid companion volume count")
                }
                Kind::Index => ensure!(
                    next == self.rows().div_ceil(ROWS),
                    "invalid companion index count"
                ),
            }
        }
        Ok(())
    }

    pub fn verify_group(&self, payload: &Payload, index: usize, bytes: &[u8]) -> Result<Vec<Pin>> {
        let g = self.groups.get(index).context("unknown descriptor group")?;
        g.page.check(bytes)?;
        payload.page(index, bytes)?;
        let p: Page = serde_json::from_slice(bytes)?;
        ensure!(
            p.format == "vigilo/evaluator-descriptors/v1"
                && p.kind == g.kind
                && p.first == g.first
                && p.members.len() == g.count
                && serde_json::to_vec(&p)? == bytes,
            "invalid descriptor page"
        );
        let rows = self.rows();
        for (i, m) in p.members.iter().enumerate() {
            m.validate(1 << 30)?;
            let offset = g.first + i;
            match g.kind {
                Kind::Objects if offset == 0 => ensure!(
                    m.bytes == self.summary.inventory_bytes
                        && m.blake3 == self.summary.inventory_blake3,
                    "inventory differs"
                ),
                Kind::Index => ensure!(
                    m.bytes == ((rows - offset * ROWS).min(ROWS) * WIDTH) as u64,
                    "index page length differs"
                ),
                _ => {}
            }
        }
        Ok(p.members)
    }
}

impl Cases {
    /// Reconstruct one canonical descriptor page at a time. Group boundaries
    /// and offsets were checked during record authentication. Never accept
    /// extra portable files or require a registry to retrieve these pages.
    pub(super) fn verify_replay(
        &self,
        members: &[crate::evaluator_companions::Member],
        index: std::fs::File,
    ) -> Result<()> {
        let mut groups = self.groups.iter().peekable();
        let mut batch = Vec::with_capacity(GROUP);
        let mut push = |kind: Kind, pin: Pin| -> Result<()> {
            let group = groups.peek().context("unexpected companion member")?;
            ensure!(
                group.kind == kind,
                "official companion object sequence differs"
            );
            batch.push(pin);
            if batch.len() == group.count {
                let mut page = Page {
                    first: group.first,
                    format: "vigilo/evaluator-descriptors/v1".into(),
                    kind,
                    members: std::mem::take(&mut batch),
                };
                group.page.check(&serde_json::to_vec(&page)?)?;
                page.members.clear();
                batch = page.members;
                groups.next();
            }
            Ok(())
        };
        for member in members {
            push(
                Kind::Objects,
                Pin {
                    bytes: member.bytes,
                    blake3: member.digest.to_string(),
                },
            )?;
        }
        crate::core_evaluators::companions::index_pages(index, &self.summary, |bytes, hash| {
            push(
                Kind::Index,
                Pin {
                    bytes,
                    blake3: hash.to_string(),
                },
            )
        })?;
        ensure!(groups.next().is_none(), "incomplete official descriptors");
        Ok(())
    }
}

#[test]
fn replay_spans_object_groups_and_a_partial_final_index_page() -> Result<()> {
    use std::io::{
        BufWriter,
        Seek,
        Write,
    };

    use serde_json::json;

    use crate::evaluator_companions::Member;

    fn pin(data: &[u8]) -> serde_json::Value {
        json!({"blake3":blake3::hash(data).to_string(),"bytes":data.len()})
    }
    let mut members = Vec::new();
    let mut objects = Vec::new();
    for i in 0..996u32 {
        let bytes = i.to_le_bytes();
        members.push(Member {
            name: i.to_string(),
            bytes: 4,
            digest: blake3::hash(&bytes),
        });
        objects.push(pin(&bytes));
    }
    let mut spool = BufWriter::new(tempfile::tempfile()?);
    let mut index = Vec::new();
    for i in 0..=65536 {
        let id = uuid::Uuid::from_u128(i);
        writeln!(spool, r#"["{id}","sample"]"#)?;
        index.extend_from_slice(id.as_bytes());
        index.push(0);
    }
    spool.rewind()?;
    let mut spool = spool.into_inner().map_err(|e| e.into_error())?;
    let pages = index.chunks(65536 * 17).map(pin).collect::<Vec<_>>();
    let mut groups = Vec::new();
    for (kind, pins) in [("objects", objects), ("index", pages)] {
        for (i, chunk) in pins.chunks(256).enumerate() {
            let mut page = json!({"format":"vigilo/evaluator-descriptors/v1","first":i*256,"kind":kind,"members":chunk});
            page.sort_all_objects();
            groups.push(json!({"kind":kind,"first":i*256,"count":chunk.len(),"page":pin(&serde_json::to_vec(&page)?)}));
        }
    }
    let document = json!({"summary":{
        "inventory_bytes":4,"inventory_blake3":members[0].digest.to_string(),
        "root_bytes":1,"root_blake3":"a".repeat(64),"task_types":["sample"],
        "collections":[{"name":"sample","tasks":[0],"file_count":1,"case_count":65537}]
    },"groups":groups});
    let cases: Cases = serde_json::from_slice(&serde_json::to_vec(&document)?)?;
    cases.validate()?;
    cases.verify_replay(&members, spool.try_clone()?)?;
    spool.rewind()?;
    members.swap(255, 256);
    assert!(cases.verify_replay(&members, spool).is_err());
    Ok(())
}
