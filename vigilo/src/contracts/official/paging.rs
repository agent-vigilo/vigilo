//! Stateless continuation for one discovery query. The checksum detects
//! corruption only. Use the effective pin to authenticate the directory,
//! then check the position against signed ranges before any page lookup.
use anyhow::{
    Context,
    Result,
    ensure,
};
use base64::{
    Engine as _,
    engine::general_purpose::URL_SAFE_NO_PAD,
};
use serde::Serialize;

use super::{
    Query,
    SnapshotPin,
};

/// First unexamined row. External pages and offsets are zero-based.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Position {
    Inline(usize),
    Page { index: usize, offset: usize },
}

impl Position {
    /// Use authenticated counts from the snapshot or the selected name.
    pub fn check(self, inline: usize, count: impl FnOnce(usize) -> Option<usize>) -> Result<()> {
        let valid = match self {
            Self::Inline(offset) => offset > 0 && offset < inline,
            Self::Page { index, offset } => count(index).is_some_and(|n| offset < n),
        };
        ensure!(valid, "invalid official cursor position");
        Ok(())
    }
}

#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct Cursor(String);
impl Cursor {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Query {
    fn scope(&self) -> blake3::Hash {
        let (tag, value) = match self {
            Self::List => ("list", ""),
            Self::Search(search) => ("search", search.0.as_str()),
            Self::Versions(name) => ("versions", name.as_str()),
        };
        let mut hasher = blake3::Hasher::new_derive_key("vigilo official discovery cursor v1");
        hasher
            .update(tag.as_bytes())
            .update(&[0])
            .update(value.as_bytes())
            .finalize()
    }
}

/// The limit can change on continuation. The query and snapshot cannot.
#[derive(Debug)]
pub struct PageRequest {
    query: Query,
    limit: usize,
    pin: Option<SnapshotPin>,
    position: Option<Position>,
}

impl PageRequest {
    pub fn new(
        query: Query,
        limit: Option<usize>,
        pin: Option<SnapshotPin>,
        cursor: Option<&str>,
    ) -> Result<Self> {
        let limit = limit.unwrap_or(50);
        ensure!(
            (1..=200).contains(&limit),
            "official page limit must be 1..=200"
        );
        let mut request = Self {
            query,
            limit,
            pin,
            position: None,
        };
        if let Some(text) = cursor {
            // Fixed-width v1. Two digests, query scope, block number,
            // offset and checksum. Block zero denotes the inline names.
            ensure!(text.len() == 181, "invalid official cursor length");
            let raw = URL_SAFE_NO_PAD.decode(
                text.strip_prefix("c1.")
                    .context("unknown official cursor")?,
            )?;
            ensure!(
                raw.len() == 133 && blake3::hash(&raw[..101]).as_bytes() == &raw[101..],
                "corrupt official cursor"
            );
            ensure!(
                request.query.scope().as_bytes() == &raw[64..96],
                "official cursor query changed"
            );
            let snapshot = SnapshotPin {
                manifest: raw[..32].try_into()?,
                root: raw[32..64].try_into()?,
            };
            ensure!(
                pin.is_none_or(|p| p == snapshot),
                "official cursor snapshot changed"
            );
            let block = u32::from_be_bytes(raw[96..100].try_into()?);
            let offset = usize::from(raw[100]);
            let position = if block == 0 {
                Position::Inline(offset)
            } else {
                Position::Page {
                    index: (block - 1) as usize,
                    offset,
                }
            };
            request.validate(position)?;
            request.pin = Some(snapshot);
            request.position = Some(position);
        }
        Ok(request)
    }

    pub fn query(&self) -> &Query {
        &self.query
    }
    pub fn limit(&self) -> usize {
        self.limit
    }
    pub fn pin(&self) -> Option<SnapshotPin> {
        self.pin
    }
    pub(crate) fn position(&self) -> Option<Position> {
        self.position
    }

    fn validate(&self, pos: Position) -> Result<()> {
        let valid = match pos {
            Position::Inline(offset) => {
                !matches!(self.query, Query::Versions(_)) && (1..100).contains(&offset)
            }
            Position::Page { offset, .. } => offset < 200,
        };
        ensure!(valid, "invalid official cursor position");
        Ok(())
    }

    pub(crate) fn continuation(&self, pin: SnapshotPin, next: Position) -> Result<Cursor> {
        self.validate(next)?;
        ensure!(
            self.pin.is_none_or(|p| p == pin),
            "official cursor snapshot changed"
        );
        ensure!(
            self.position.is_none_or(|p| p < next),
            "official cursor did not advance"
        );
        let (block, offset) = match next {
            Position::Inline(offset) => (0, offset),
            Position::Page { index, offset } => (
                u32::try_from(index)?
                    .checked_add(1)
                    .context("official page overflow")?,
                offset,
            ),
        };
        let mut raw = Vec::with_capacity(133);
        raw.extend(pin.manifest);
        raw.extend(pin.root);
        raw.extend(self.query.scope().as_bytes());
        raw.extend(block.to_be_bytes());
        raw.push(offset as u8);
        raw.extend(blake3::hash(&raw).as_bytes());
        Ok(Cursor(format!("c1.{}", URL_SAFE_NO_PAD.encode(raw))))
    }
}
