//! Bounded canonical JSON and sequential JSONL codecs.
//!
//! Reference integrity precedes parsing. Strict JSON parsing rejects duplicate
//! keys recursively, including user data, instead of silently discarding fields.
//! Both decoders require a VerifiedObject byte-integrity proof. Metadata decoding
//! parses field types; callers explicitly validate semantics before use. Segment
//! decoding returns a header awaiting validation, then a reader parses and
//! validates one source case at a time. Encoding uses a capped writer before
//! canonicalization. Successful full consumption is required before
//! publication, so no valid prefix can authorize a truncated object.

use std::{
    collections::BTreeSet,
    fmt,
    io::{
        self,
        Write,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Deserializer,
    Serialize,
    de::{
        self,
        MapAccess,
        SeqAccess,
        Visitor,
    },
};
use serde_json::Value;
use uuid::Uuid;

use super::{
    CaseRecord,
    CaseSegmentHeader,
    FormatLimits,
    StorageDocument,
    StorageFormat,
    VerifiedObject,
    formats::range,
    identity::canonical_json,
};

struct CappedWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for CappedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("encoded object exceeds byte limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Limits serialized bytes before allocating a recursively sorted JSON value.
pub(super) fn compact<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>> {
    compact_at(value, limit, None)
}

fn compact_at<T: Serialize>(value: &T, limit: usize, local: Option<i32>) -> Result<Vec<u8>> {
    let mut writer = CappedWriter {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value)
        .context("encoded object exceeds byte limit or cannot be serialized")?;
    let mut parsed = strict_json(&writer.bytes)?;
    if let Some(ordinal) = local {
        parsed["case_ordinal"] = Value::from(ordinal);
    }
    let bytes = serde_json::to_vec(&canonical_json(&parsed))?;
    ensure!(bytes.len() <= limit, "canonical object exceeds byte limit");
    Ok(bytes)
}

struct StrictValue(Value);

impl<'de> Deserialize<'de> for StrictValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct StrictVisitor;
        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = StrictValue;
            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("JSON without duplicate keys")
            }
            fn visit_bool<E: de::Error>(self, value: bool) -> std::result::Result<Self::Value, E> {
                Ok(StrictValue(Value::Bool(value)))
            }
            fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<Self::Value, E> {
                Ok(StrictValue(value.into()))
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<Self::Value, E> {
                Ok(StrictValue(value.into()))
            }
            fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<Self::Value, E> {
                serde_json::Number::from_f64(value)
                    .map(|n| StrictValue(Value::Number(n)))
                    .ok_or_else(|| E::custom("nonfinite JSON number"))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Self::Value, E> {
                Ok(StrictValue(Value::String(value.to_owned())))
            }
            fn visit_string<E: de::Error>(
                self,
                value: String,
            ) -> std::result::Result<Self::Value, E> {
                Ok(StrictValue(Value::String(value)))
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(StrictValue(Value::Null))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some(StrictValue(value)) = seq.next_element()? {
                    values.push(value);
                }
                Ok(StrictValue(Value::Array(values)))
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut values = serde_json::Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if values.contains_key(&key) {
                        return Err(de::Error::custom(format!("duplicate JSON key {key}")));
                    }
                    let StrictValue(value) = map.next_value()?;
                    values.insert(key, value);
                }
                Ok(StrictValue(Value::Object(values)))
            }
        }
        deserializer.deserialize_any(StrictVisitor)
    }
}

/// Parse admitted JSON bytes without silently discarding duplicate object keys.
/// Callers bound input size before parsing; storage decoding additionally requires
/// byte verification and canonical stored encodings through the typed decoders.
pub(crate) fn strict_json(bytes: &[u8]) -> Result<Value> {
    let StrictValue(value) = serde_json::from_slice(bytes).context("invalid object JSON")?;
    Ok(value)
}

fn parse<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    let value = strict_json(bytes)?;
    ensure!(
        serde_json::to_vec(&canonical_json(&value))? == bytes,
        "object JSON is not compact canonical UTF-8"
    );
    serde_json::from_value(value).context("invalid stored fields")
}

/// Encodes validated metadata within its schema's byte budget, without I/O.
pub(crate) fn encode<T: StorageDocument>(document: &T, limits: &FormatLimits) -> Result<Vec<u8>> {
    limits.validate()?;
    // Bound encoding before local validation can clone arbitrary source values.
    let bytes = compact(document, T::SCHEMA.byte_limit(limits))?;
    document.validate(limits)?;
    Ok(bytes)
}

/// Parses verified metadata with strict JSON, canonical bytes, and field types.
/// Semantic validation is explicit: call StorageDocument::validate before use.
pub(crate) fn decode<T: StorageDocument>(object: &VerifiedObject<'_>) -> Result<T> {
    ensure!(
        object.reference().schema == T::SCHEMA,
        "reference schema does not match requested document"
    );
    parse(object.bytes())
}

/// Encodes an already bounded slice; ingestion uses CaseSegmentBuilder for streaming splits.
pub(crate) fn encode_segment(
    header: &CaseSegmentHeader,
    records: &[CaseRecord],
    limits: &FormatLimits,
) -> Result<Vec<u8>> {
    let mut builder = CaseSegmentBuilder::new(header.dataset_id, header.ordinal_start, limits)?;
    ensure!(
        header.schema == StorageFormat::CaseSegment,
        "invalid segment schema"
    );
    for record in records {
        ensure!(
            builder.try_push(record)?,
            "segment exceeds configured case or byte limit"
        );
    }
    ensure!(
        builder.end == header.ordinal_end,
        "segment header/count mismatch"
    );
    builder.finish()
}

/// Bounded encoded staging for one case segment. A full segment returns false without
/// consuming the candidate; callers flush it and retry the same record next.
#[derive(Debug)]
pub(crate) struct CaseSegmentBuilder {
    dataset_id: Uuid,
    start: i32,
    end: i32,
    limits: FormatLimits,
    records: Vec<u8>,
    first: Option<Uuid>,
    last: Option<Uuid>,
    ids: BTreeSet<Uuid>,
}

impl CaseSegmentBuilder {
    pub(crate) fn new(dataset_id: Uuid, ordinal_start: i32, limits: &FormatLimits) -> Result<Self> {
        limits.validate()?;
        ensure!(
            (0..i32::MAX).contains(&ordinal_start),
            "invalid segment start"
        );
        Ok(Self {
            dataset_id,
            start: ordinal_start,
            end: ordinal_start,
            limits: limits.clone(),
            records: Vec::new(),
            first: None,
            last: None,
            ids: BTreeSet::new(),
        })
    }

    /// Check framing during source admission without re-encoding every header.
    /// Two i32 ordinals and the fixed schema and UUID fit within 256 bytes.
    pub(crate) fn check_single(
        dataset: Uuid,
        ordinal: i32,
        bytes: usize,
        limits: &FormatLimits,
    ) -> Result<()> {
        // The spool contains the global ordinal. A single-case page always
        // encodes zero, even when the global position has more digits.
        ensure!((0..i32::MAX).contains(&ordinal), "invalid case ordinal");
        let local_bytes = bytes.saturating_sub(ordinal.checked_ilog10().unwrap_or(0) as usize);
        let available = limits.segment.max_bytes.saturating_sub(local_bytes);
        if available < 256 {
            let builder = Self::new(dataset, ordinal, limits)?;
            let header = compact(&builder.header(ordinal + 1), limits.segment.max_bytes)?;
            ensure!(
                header.len() + 2 <= available,
                "single case plus header exceeds segment byte limit"
            );
        }
        Ok(())
    }

    fn header(&self, end: i32) -> CaseSegmentHeader {
        CaseSegmentHeader {
            schema: StorageFormat::CaseSegment,
            dataset_id: self.dataset_id,
            ordinal_start: 0,
            ordinal_end: end - self.start,
        }
    }

    /// Accounts for the updated header and both LF terminators before accepting.
    /// Oversized single records are errors; they never create an empty object.
    pub(crate) fn try_push(&mut self, record: &CaseRecord) -> Result<bool> {
        ensure!(
            record.case_ordinal == self.end,
            "segment ordinal gap or overlap"
        );
        let end = self
            .end
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("segment end exceeds i32"))?;
        if self.ids.len() == self.limits.segment.max_cases {
            return Ok(false);
        }
        let encoded = compact_at(
            record,
            self.limits.segment.max_bytes,
            Some(self.end - self.start),
        )?;
        let header = compact(&self.header(end), self.limits.segment.max_bytes)?;
        let new_bytes = header
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_add(self.records.len()))
            .and_then(|n| n.checked_add(encoded.len()))
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| anyhow::anyhow!("segment byte count overflow"))?;
        if new_bytes > self.limits.segment.max_bytes {
            ensure!(
                !self.ids.is_empty(),
                "single case plus header exceeds segment byte limit"
            );
            return Ok(false);
        }
        // A split retries this record. Verify it once, before the accepting
        // segment mutates any state.
        let case = record.validate()?;
        ensure!(!self.ids.contains(&case.id), "duplicate case ID in segment");
        self.records.extend_from_slice(&encoded);
        self.records.push(b'\n');
        self.first.get_or_insert(case.id);
        self.last = Some(case.id);
        self.ids.insert(case.id);
        self.end = end;
        Ok(true)
    }

    /// Page boundaries are hints for grouping the next publication.
    pub(crate) fn edges(&self) -> (Option<Uuid>, Option<Uuid>) {
        (self.first, self.last)
    }

    pub(crate) fn finish(self) -> Result<Vec<u8>> {
        ensure!(!self.ids.is_empty(), "empty case segment");
        let mut bytes = compact(&self.header(self.end), self.limits.segment.max_bytes)?;
        bytes.push(b'\n');
        bytes.extend_from_slice(&self.records);
        ensure!(
            bytes.len() <= self.limits.segment.max_bytes,
            "segment exceeds byte limit"
        );
        Ok(bytes)
    }
}

/// A verified byte slice decoded one case at a time. Dropping it early does not
/// validate the suffix; full-file validation requires exhaustion or
/// validate_remaining(), as used when validating ingestion or test inputs.
pub(crate) struct CaseSegmentReader<'a> {
    header: CaseSegmentHeader,
    lines: std::slice::Split<'a, u8, fn(&u8) -> bool>,
    ordinal: i32,
    ids: BTreeSet<Uuid>,
    terminal: bool,
    failed: bool,
}

/// A decoded segment header and verified bytes awaiting semantic validation.
/// Records stay encoded until the validated reader consumes them, so decoding
/// cannot materialize an entire dataset or silently authorize a valid prefix.
pub(crate) struct DecodedCaseSegment<'a> {
    header: CaseSegmentHeader,
    bytes: &'a [u8],
}

/// Parses the JSONL framing and header of an integrity-verified case segment.
/// Performs no storage I/O; case records stay encoded until the reader uses them.
/// Call validate() to check header semantics and obtain a streaming case reader.
pub(crate) fn decode_case_segment<'a>(
    object: &VerifiedObject<'a>,
) -> Result<DecodedCaseSegment<'a>> {
    ensure!(
        object.reference().schema == StorageFormat::CaseSegment,
        "reference is not a case segment"
    );
    let bytes = object.bytes();
    ensure!(bytes.last() == Some(&b'\n'), "segment must end with LF");
    let header_end = bytes
        .iter()
        .position(|byte| *byte == b'\n')
        .ok_or_else(|| anyhow::anyhow!("missing segment header"))?;
    let header = parse(&bytes[..header_end])?;
    Ok(DecodedCaseSegment { header, bytes })
}

impl<'a> DecodedCaseSegment<'a> {
    /// Verify the local page against a pinned global range. Expose only global
    /// ordinals to membership, planning, export and worker consumers.
    pub(crate) fn validate_at(
        self,
        limits: &FormatLimits,
        dataset: Uuid,
        start: i32,
        end: i32,
    ) -> Result<CaseSegmentReader<'a>> {
        range(start, end)?;
        let mut reader = self.validate(limits)?;
        ensure!(
            reader.header.dataset_id == dataset && reader.header.ordinal_end == end - start,
            "segment/index membership mismatch"
        );
        reader.header.ordinal_start = start;
        reader.header.ordinal_end = end;
        reader.ordinal = start;
        Ok(reader)
    }

    /// Validates header policy before yielding a reader that parses and validates
    /// one case at a time. Full-file validation requires successful exhaustion or
    /// validate_remaining() before initial publication.
    pub(crate) fn validate(self, limits: &FormatLimits) -> Result<CaseSegmentReader<'a>> {
        limits.validate()?;
        ensure!(
            self.bytes.len() <= limits.segment.max_bytes,
            "segment exceeds byte limit"
        );
        ensure!(
            self.header.schema == StorageFormat::CaseSegment,
            "invalid segment schema"
        );
        ensure!(
            self.header.ordinal_start == 0,
            "page must start at local ordinal zero"
        );
        range(self.header.ordinal_start, self.header.ordinal_end)?;
        ensure!(
            usize::try_from(self.header.ordinal_end - self.header.ordinal_start)?
                <= limits.segment.max_cases,
            "segment case count exceeds limit"
        );
        let mut lines =
            self.bytes[..self.bytes.len() - 1].split((|b: &u8| *b == b'\n') as fn(&u8) -> bool);
        lines.next();
        Ok(CaseSegmentReader {
            ordinal: self.header.ordinal_start,
            header: self.header,
            lines,
            ids: BTreeSet::new(),
            terminal: false,
            failed: false,
        })
    }
}

impl Iterator for CaseSegmentReader<'_> {
    type Item = Result<CaseRecord>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_with_id()
            .map(|result| result.map(|(record, _)| record))
    }
}

impl CaseSegmentReader<'_> {
    /// Return the UUID checked for uniqueness alongside its validated record.
    pub(super) fn next_with_id(&mut self) -> Option<Result<(CaseRecord, Uuid)>> {
        if self.terminal {
            return None;
        }
        let result = (|| {
            let Some(line) = self.lines.next() else {
                self.terminal = true;
                ensure!(
                    self.ordinal == self.header.ordinal_end,
                    "truncated segment record count"
                );
                return Ok(None);
            };
            ensure!(
                self.ordinal < self.header.ordinal_end,
                "too many segment records"
            );
            let mut record: CaseRecord = parse(line)?;
            ensure!(
                record.case_ordinal == self.ordinal - self.header.ordinal_start,
                "segment ordinal gap or overlap"
            );
            record.case_ordinal = self.ordinal;
            let case = record.validate()?;
            ensure!(self.ids.insert(case.id), "duplicate case ID in segment");
            self.ordinal += 1;
            Ok(Some((record, case.id)))
        })();
        match result {
            Ok(record) => record.map(Ok),
            Err(error) => {
                self.terminal = true;
                self.failed = true;
                Some(Err(error))
            }
        }
    }

    /// Returns the immutable header used to validate record membership.
    pub(crate) fn header(&self) -> &CaseSegmentHeader {
        &self.header
    }

    /// Consumes remaining records and checks their content and final record count.
    /// Use this to complete full-file validation after a partial read. Existing
    /// validation errors remain failures. This does not execute cases or require
    /// workers to revalidate unassigned records in published immutable files.
    pub(crate) fn validate_remaining(self) -> Result<()> {
        ensure!(!self.failed, "segment reader already failed");
        for record in self {
            record?;
        }
        Ok(())
    }
}
