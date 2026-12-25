//! Bounded input preparation and external duplicate-ID validation.
//!
//! JSONL admits one bounded source record at a time. Conventional JSON/YAML
//! documents have an explicit 8 MiB input cap; the versioned JSONL path supports
//! large datasets without retaining all cases. Canonical records and UUIDs are
//! spooled privately, with one process-wide preparation permit owned by callers.
//! External sorting uses 1 MiB runs and 32-way merges, never a global ID set.
use std::{
    fs::File,
    io::{
        BufRead,
        BufReader,
        BufWriter,
        Read,
        Write,
    },
    path::Path,
    sync::Arc,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    de::{
        DeserializeSeed,
        Error,
        MapAccess,
        SeqAccess,
        Visitor,
    },
};
use serde_json::Value;
use tokio::sync::{
    OwnedSemaphorePermit,
    Semaphore,
};
use tokio_util::sync::CancellationToken;

use super::sources::{
    CaseFiles,
    Root,
    Rows,
};
use crate::{
    contracts::{
        case_storage::{
            identity::{
                DatasetIdentity,
                DatasetIdentityBuilder,
                canonical_json,
            },
            *,
        },
        run::DatasetCase,
    },
    operations::evaluators::EvaluatorClient,
};
static PREPARATION: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
const MIB: u64 = 1024 * 1024;
const SPOOL_CAP: u64 = 8 * 1024 * MIB;
pub(crate) const SOURCE_CAP: u64 = 8 * 1024 * MIB;
pub(crate) const DOCUMENT_CAP: u64 = 8 * MIB;

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub(crate) enum InputFormat {
    #[value(skip)]
    Inline,
    Json,
    Yaml,
    Jsonl,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    schema: String,
    fields: Value,
}

pub(crate) struct Prepared {
    pub records: tempfile::NamedTempFile,
    pub(super) assets: super::assets::PreparedAssets,
    pub(super) ids: tempfile::TempDir,
    pub fields: DatasetSourceFields,
    pub identity: DatasetIdentity,
    pub limits: FormatLimits,
    pub caller: Option<crate::db::scope::UserContext>,
    _reservation: OwnedSemaphorePermit,
}
impl Prepared {
    /// Recompute ordered membership only when a retry omitted the dataset
    /// UUID and the authorized registration already chose one. No source
    /// is reopened and no database connection is held during the pass.
    pub(crate) async fn reconcile(
        &mut self,
        stored: &DatasetIdentity,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if self.identity == *stored {
            return Ok(());
        }
        ensure!(
            self.fields.generated_id.is_some()
                && self.identity.dataset_hash == stored.dataset_hash
                && self.identity.files_hash == stored.files_hash,
            "dataset changed while resuming run"
        );
        let mut fields = self.fields.clone();
        fields.generated_id = Some(stored.dataset_id);
        let limits = self.limits.clone();
        let file = self.records.reopen()?;
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        let (fields, hash, version, count) = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut reader = BufReader::new(file);
            let mut builder = DatasetIdentityBuilder::new(&fields, &limits)?;
            loop {
                cancelled(&token)?;
                let bytes = line(&mut reader, limits.segment.max_bytes)?;
                if bytes.is_empty() {
                    break;
                }
                builder.push(&serde_json::from_slice(&bytes)?)?;
            }
            let (hash, version, count) = builder.finish()?;
            Ok((fields, hash, version, count))
        })
        .await??;
        ensure!(
            version == stored.dataset_version_id
                && hash == stored.dataset_hash
                && count == stored.case_count
                && stored.dataset_version == self.identity.dataset_version,
            "dataset membership changed during retry"
        );
        self.fields = fields;
        self.identity = stored.clone();
        Ok(())
    }
}

/// Preparation is explicitly admitted once per process, including files retained
/// during upload. Cancellation also interrupts the blocking parser/sorter.
#[cfg(test)]
pub(crate) async fn prepare(
    path: std::path::PathBuf,
    format: InputFormat,
    limits: FormatLimits,
    cancel: &CancellationToken,
) -> Result<Prepared> {
    prepare_file(path, format, limits, None, cancel).await
}
pub(crate) async fn prepare_file(
    path: std::path::PathBuf,
    format: InputFormat,
    limits: FormatLimits,
    registry: Option<EvaluatorClient>,
    cancel: &CancellationToken,
) -> Result<Prepared> {
    limits.validate()?;
    let reservation = reserve(cancel).await?;
    prepared(
        path,
        format,
        limits,
        cancel,
        reservation,
        None,
        Root::Manifest.registry(registry),
    )
    .await
}

async fn reserve(cancel: &CancellationToken) -> Result<OwnedSemaphorePermit> {
    let pool = PREPARATION
        .get_or_init(|| Arc::new(Semaphore::new(1)))
        .clone();
    Ok(
        tokio::select! {biased;_=cancel.cancelled()=>anyhow::bail!("dataset preparation cancelled"),permit=pool.acquire_owned()=>permit?},
    )
}

/// Receive one admitted stream into private bounded scratch space before using
/// the same parser/sorter as file inputs. No caller path is accepted or opened.
pub(crate) async fn prepare_reader<R: tokio::io::AsyncRead + Unpin + Send>(
    reader: R,
    files: Option<Arc<dyn CaseFiles>>,
    format: InputFormat,
    limits: FormatLimits,
    registry: Option<EvaluatorClient>,
    cancel: &CancellationToken,
) -> Result<Prepared> {
    use tokio::io::AsyncReadExt;
    limits.validate()?;
    let reservation = reserve(cancel).await?;
    let source = tempfile::NamedTempFile::new()?;
    let mut file = tokio::fs::File::from_std(source.reopen()?);
    let cap = match format {
        InputFormat::Jsonl => SOURCE_CAP,
        _ => DOCUMENT_CAP,
    };
    let mut reader = reader.take(cap + 1);
    let length = tokio::select! {biased;
        _=cancel.cancelled()=>anyhow::bail!("dataset preparation cancelled"),
        copied=tokio::io::copy(&mut reader,&mut file)=>copied?,
    };
    ensure!(
        length <= cap,
        "dataset source exceeds input format size limit"
    );
    use tokio::io::AsyncWriteExt;
    file.flush().await?;
    drop(file);
    prepared(
        source.path().to_owned(),
        format,
        limits,
        cancel,
        reservation,
        Some(source),
        Root::Reader(files).registry(registry),
    )
    .await
}

async fn prepared(
    path: std::path::PathBuf,
    format: InputFormat,
    limits: FormatLimits,
    cancel: &CancellationToken,
    reservation: OwnedSemaphorePermit,
    source: Option<tempfile::NamedTempFile>,
    root: Root,
) -> Result<Prepared> {
    let token = cancel.child_token();
    let _cancel_on_drop = token.clone().drop_guard();
    let caller = match &root {
        Root::Registry(_, r) => r.source_caller(),
        _ => None,
    };
    let (output, reservation) = tokio::task::spawn_blocking(move || {
        let _source = source;
        prepare_sync(&path, format, limits, &token, root).map(|o| (o, reservation))
    })
    .await??;
    Ok(Prepared {
        caller,
        records: output.0,
        ids: output.4,
        assets: output.5,
        fields: output.1,
        identity: output.2,
        limits: output.3,
        _reservation: reservation,
    })
}

fn cancelled(token: &CancellationToken) -> Result<()> {
    ensure!(!token.is_cancelled(), "dataset preparation cancelled");
    Ok(())
}
struct Quota {
    used: u64,
}
impl Quota {
    fn add(&mut self, n: usize) -> Result<()> {
        self.used = self
            .used
            .checked_add(n as u64)
            .context("spool size overflow")?;
        ensure!(
            self.used <= SPOOL_CAP,
            "dataset validation spool exceeds 8 GiB"
        );
        Ok(())
    }
}

type Material = (
    tempfile::NamedTempFile,
    DatasetSourceFields,
    DatasetIdentity,
    FormatLimits,
    tempfile::TempDir,
    super::assets::PreparedAssets,
);
fn prepare_sync(
    path: &Path,
    format: InputFormat,
    limits: FormatLimits,
    cancel: &CancellationToken,
    root: Root,
) -> Result<Material> {
    let records = tempfile::NamedTempFile::new()?;
    let (fields, identity, ids, assets) = scan(
        path,
        format,
        &limits,
        cancel,
        records.reopen()?,
        |_, _| Ok(()),
        root,
    )?;
    Ok((records, fields, identity, limits, ids, assets))
}

/// Inspect the same typed cases as ingestion under its preparation permit.
/// Only the external ID sort needs scratch files. Charge canonical records
/// against the upload quota without retaining a second dataset on disk.
#[derive(Debug)]
pub(crate) struct Inspection {
    pub identity: DatasetIdentity,
    pub supplied_id: Option<uuid::Uuid>,
}
#[cfg(test)]
pub(crate) async fn inspect<T: Send + 'static>(
    path: std::path::PathBuf,
    format: InputFormat,
    cancel: &CancellationToken,
    state: T,
    visit: fn(&mut T, &DatasetCase, &[assets::Binding]) -> Result<()>,
) -> Result<(T, Inspection)> {
    inspect_with_limits(
        path,
        format,
        FormatLimits::default(),
        None,
        cancel,
        state,
        visit,
    )
    .await
}

pub(crate) async fn inspect_with_limits<T: Send + 'static>(
    path: std::path::PathBuf,
    format: InputFormat,
    limits: FormatLimits,
    registry: Option<EvaluatorClient>,
    cancel: &CancellationToken,
    mut state: T,
    visit: fn(&mut T, &DatasetCase, &[assets::Binding]) -> Result<()>,
) -> Result<(T, Inspection)> {
    let reservation = reserve(cancel).await?;
    let token = cancel.child_token();
    let _guard = token.clone().drop_guard();
    tokio::task::spawn_blocking(move || {
        let _permit = reservation;
        let (fields, identity, _ids, _assets) = scan(
            &path,
            format,
            &limits,
            &token,
            std::io::sink(),
            |case, bindings| visit(&mut state, case, bindings),
            Root::Manifest.registry(registry),
        )?;
        Ok((
            state,
            Inspection {
                supplied_id: fields.generated_id.is_none().then_some(identity.dataset_id),
                identity,
            },
        ))
    })
    .await?
}

/// Bound reads even if the file grows after opening. One extra byte
/// distinguishes an exactly full document from a truncated prefix.
pub(crate) fn document(reader: impl Read, kind: &str) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(DOCUMENT_CAP + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= DOCUMENT_CAP, "{kind} exceeds 8 MiB");
    Ok(bytes)
}

fn scan(
    path: &Path,
    format: InputFormat,
    limits: &FormatLimits,
    cancel: &CancellationToken,
    output: impl Write,
    mut visit: impl FnMut(&DatasetCase, &[assets::Binding]) -> Result<()>,
    root: Root,
) -> Result<(
    DatasetSourceFields,
    DatasetIdentity,
    tempfile::TempDir,
    super::assets::PreparedAssets,
)> {
    cancelled(cancel)?;
    let file = File::open(path).context("opening dataset input")?;
    ensure!(
        file.metadata()?.is_file(),
        "dataset input must be a regular file"
    );
    ensure!(
        file.metadata()?.len() <= SOURCE_CAP,
        "dataset source exceeds 8 GiB"
    );
    let mut reader = BufReader::new(file);
    let header_bytes;
    let mut rows = None;
    let (fields, mut conventional) = match format {
        InputFormat::Jsonl => {
            let line = line(&mut reader, limits.source_bytes).context("JSONL header at line 1")?;
            header_bytes = line.len() as u64;
            let h: Header =
                serde_json::from_value(strict_json(&line).context("JSONL header at line 1")?)
                    .context("JSONL header at line 1")?;
            ensure!(
                h.schema == "vigilo/dataset-upload/v1",
                "unknown dataset upload schema"
            );
            (h.fields, None)
        }
        InputFormat::Json | InputFormat::Yaml | InputFormat::Inline => {
            let bytes = document(&mut reader, "JSON/YAML dataset")?;
            header_bytes = bytes.len() as u64;
            let mut value = match format {
                InputFormat::Json => strict_json(&bytes)?,
                _ => yaml(&bytes)?,
            };
            let object = value
                .as_object_mut()
                .context("dataset input must be an object")?;
            let cases = object
                .remove("cases")
                .context("dataset cases are missing")?;
            match cases {
                Value::Array(cases) => (value, Some(cases.into_iter())),
                Value::Object(_) => {
                    ensure!(
                        !matches!(format, InputFormat::Inline),
                        "cases.files requires a dataset file"
                    );
                    rows = Some(Rows::new(cases, root.clone(), path, limits.assets, cancel)?);
                    (value, None)
                }
                _ => anyhow::bail!("dataset cases must be an array or files selection"),
            }
        }
    };
    let mut fields = DatasetSourceFields {
        schema: StorageFormat::DatasetSourceFields,
        cases_present: true,
        generated_id: fields.get("dataset_id").is_none().then(uuid::Uuid::now_v7),
        files: Vec::new(),
        fields,
    };
    encode(&fields, limits)?;
    let dataset = fields.resolved()?;
    ensure!(
        dataset
            .dataset_version
            .as_ref()
            .is_none_or(|v| v.len() <= 1024),
        "dataset version exceeds 1024 bytes"
    );
    let mut identity = DatasetIdentityBuilder::new(&fields, limits)?;
    let mut output = BufWriter::new(output);
    let mut number = 1_u64;
    let ids = tempfile::tempdir()?;
    let mut idfile = BufWriter::new(File::create(ids.path().join("ids"))?);
    let mut quota = Quota { used: 0 };
    let mut source_bytes = header_bytes;
    let mut assets = super::assets::PreparedAssets::default();
    loop {
        cancelled(cancel)?;
        let location = || match format {
            InputFormat::Jsonl => format!("JSONL line {}", number + 1),
            _ => format!("dataset case {number}"),
        };
        let source = if let Some(files) = rows.as_mut() {
            let Some(source) = files.next(limits.segment.max_bytes, &mut source_bytes)? else {
                break;
            };
            source
        } else if let Some(cases) = conventional.as_mut() {
            match cases.next() {
                Some(v) => v,
                None => break,
            }
        } else {
            let raw = line(&mut reader, limits.segment.max_bytes).with_context(location)?;
            if raw.is_empty() {
                break;
            }
            source_bytes = source_bytes
                .checked_add(raw.len() as u64)
                .context("source byte overflow")?;
            ensure!(source_bytes <= SOURCE_CAP, "dataset source exceeds 8 GiB");
            strict_json(&raw).with_context(location)?
        };
        let location = || match &rows {
            Some(files) => format!("{}:{}", files.ranges.last().unwrap().label(), files.line),
            None => location(),
        };
        let (record, case) = if source.get("assets").is_some() {
            ensure!(
                !matches!(format, InputFormat::Inline),
                "case assets require an explicit file source"
            );
            let bindings = assets
                .resolve(
                    &source,
                    rows.as_ref().map_or(&root, |r| &r.active),
                    path,
                    limits.assets,
                    cancel,
                )
                .with_context(location)?;
            identity.push_resolved(source, bindings)
        } else {
            identity.push_source(source)
        }
        .with_context(location)?;
        let id = case.id;
        visit(&case, &record.bindings).with_context(location)?;
        drop(case);
        let encoded = serde_json::to_vec(&canonical_json(&serde_json::to_value(&record)?))?;
        // Include the segment header and both LF delimiters for a case
        // that would need an entire segment to itself.
        CaseSegmentBuilder::check_single(
            dataset.dataset_id,
            record.case_ordinal,
            encoded.len(),
            limits,
        )
        .with_context(location)?;
        number += 1;
        quota.add(encoded.len() + 1 + 20)?;
        output.write_all(&encoded)?;
        output.write_all(b"\n")?;
        idfile.write_all(id.as_bytes())?;
        idfile.write_all(&record.case_ordinal.to_be_bytes())?;
    }
    output.flush()?;
    idfile.flush()?;
    drop(output);
    drop(idfile);
    let (dataset_hash, dataset_version_id, case_count) = identity.finish()?;
    if let Some(files) = rows {
        fields.files = files.ranges;
        encode(&fields, limits)?;
    }
    let files_hash = fields.files_hash()?;
    unique_ids(
        ids.path(),
        case_count as usize,
        &mut quota,
        cancel,
        &fields.files,
        matches!(format, InputFormat::Jsonl),
    )?;
    Ok((
        fields,
        DatasetIdentity {
            dataset_id: dataset.dataset_id,
            dataset_version: dataset.dataset_version,
            dataset_version_id,
            dataset_hash,
            files_hash,
            case_count,
        },
        ids,
        assets,
    ))
}

/// Read at most cap+1 bytes, requiring LF framing. Empty EOF is distinct from an
/// empty line; a malformed/oversized suffix is never silently ignored.
pub(crate) fn line(reader: &mut impl BufRead, cap: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(cap as u64 + 1).read_until(b'\n', &mut bytes)?;
    ensure!(bytes.len() <= cap, "dataset record exceeds byte limit");
    ensure!(
        bytes.is_empty() || bytes.last() == Some(&b'\n'),
        "dataset records require final LF"
    );
    ensure!(bytes.len() != 1, "empty dataset record");
    Ok(bytes)
}

fn read_id(reader: &mut impl Read) -> Result<Option<[u8; 20]>> {
    let mut id = [0_u8; 20];
    let n = reader.read(&mut id[..1])?;
    if n == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut id[1..])?;
    Ok(Some(id))
}
fn unique_ids(
    dir: &Path,
    count: usize,
    quota: &mut Quota,
    cancel: &CancellationToken,
    files: &[SourceFile],
    jsonl: bool,
) -> Result<()> {
    let location = |key: &[u8; 20]| {
        let ordinal = i32::from_be_bytes(key[16..].try_into().unwrap());
        if let Some(location) = SourceFile::location(files, ordinal) {
            location
        } else if jsonl {
            format!("JSONL line {}", i64::from(ordinal) + 2)
        } else {
            format!("case {}", ordinal + 1)
        }
    };
    let distinct = |a: &[u8; 20], b: &[u8; 20]| -> Result<()> {
        ensure!(
            a[..16] != b[..16],
            "duplicate case ID {} at {}, first seen at {}",
            uuid::Uuid::from_slice(&a[..16])?,
            location(b),
            location(a)
        );
        Ok(())
    };
    let source = dir.join("ids");
    let mut input = BufReader::new(File::open(&source)?);
    let mut runs = 0;
    loop {
        cancelled(cancel)?;
        let mut chunk = Vec::with_capacity(1_048_576 / 20);
        while chunk.len() < 1_048_576 / 20 {
            match read_id(&mut input)? {
                Some(id) => chunk.push(id),
                None => break,
            }
        }
        if chunk.is_empty() {
            break;
        }
        chunk.sort_unstable();
        for pair in chunk.windows(2) {
            distinct(&pair[0], &pair[1])?;
        }
        let mut file = BufWriter::new(File::create(dir.join(format!("0-{runs}")))?);
        for id in chunk {
            quota.add(20)?;
            file.write_all(&id)?;
        }
        file.flush()?;
        runs += 1;
    }
    drop(input);
    // Keep the ordered ID stream for bounded base-page lookups. Charge it
    // against the same scratch quota until the preparation is dropped.
    ensure!(
        std::fs::metadata(source)?.len() == count as u64 * 20,
        "case ID spool mismatch"
    );
    let mut level = 0;
    while runs > 1 {
        let mut next = 0;
        for start in (0..runs).step_by(32) {
            cancelled(cancel)?;
            let end = (start + 32).min(runs);
            let mut readers = Vec::new();
            let mut sizes = Vec::new();
            let mut heap = std::collections::BinaryHeap::new();
            for index in start..end {
                let path = dir.join(format!("{level}-{index}"));
                sizes.push(std::fs::metadata(&path)?.len());
                let mut r = BufReader::new(File::open(path)?);
                if let Some(id) = read_id(&mut r)? {
                    heap.push(std::cmp::Reverse((id, readers.len())));
                }
                readers.push(r);
            }
            let mut output =
                BufWriter::new(File::create(dir.join(format!("{}-{next}", level + 1)))?);
            let mut previous = None;
            let mut steps = 0;
            while let Some(std::cmp::Reverse((id, index))) = heap.pop() {
                if steps % 4096 == 0 {
                    cancelled(cancel)?;
                }
                steps += 1;
                if let Some(prev) = previous {
                    distinct(&prev, &id)?;
                }
                previous = Some(id);
                quota.add(20)?;
                output.write_all(&id)?;
                if let Some(id) = read_id(&mut readers[index])? {
                    heap.push(std::cmp::Reverse((id, index)));
                }
            }
            output.flush()?;
            drop(output);
            drop(readers);
            for (index, size) in (start..end).zip(sizes) {
                std::fs::remove_file(dir.join(format!("{level}-{index}")))?;
                quota.used -= size;
            }
            next += 1;
        }
        runs = next;
        level += 1;
    }
    if runs > 0 {
        std::fs::remove_file(dir.join(format!("{level}-0")))?;
    }
    Ok(())
}

// Bound expanded YAML values as well as file bytes: aliases must not amplify a
// small admitted source into an unbounded in-memory tree. Duplicate keys fail.
struct Limited<'a> {
    remaining: &'a mut usize,
    depth: usize,
}
impl<'de> DeserializeSeed<'de> for Limited<'_> {
    type Value = Value;
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        de: D,
    ) -> std::result::Result<Value, D::Error> {
        if self.depth >= 128 || *self.remaining < 64 {
            return Err(D::Error::custom(
                "expanded YAML exceeds memory/depth budget",
            ));
        }
        *self.remaining -= 64;
        de.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Limited<'_> {
    type Value = Value;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("bounded JSON-compatible YAML")
    }
    fn visit_unit<E: Error>(self) -> std::result::Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: Error>(self, v: bool) -> std::result::Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E: Error>(self, v: i64) -> std::result::Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E: Error>(self, v: u64) -> std::result::Result<Value, E> {
        Ok(v.into())
    }
    fn visit_f64<E: Error>(self, v: f64) -> std::result::Result<Value, E> {
        serde_json::Number::from_f64(v)
            .map(Value::Number)
            .ok_or_else(|| E::custom("nonfinite YAML number"))
    }
    fn visit_str<E: Error>(self, v: &str) -> std::result::Result<Value, E> {
        if v.len() > *self.remaining {
            return Err(E::custom("expanded YAML exceeds memory budget"));
        }
        *self.remaining -= v.len();
        Ok(v.into())
    }
    fn visit_string<E: Error>(self, v: String) -> std::result::Result<Value, E> {
        self.visit_str(&v)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(v) = seq.next_element_seed(Limited {
            remaining: self.remaining,
            depth: self.depth + 1,
        })? {
            values.push(v);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Value, A::Error> {
        let mut values = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if values.contains_key(&key) || key.len() > *self.remaining {
                return Err(A::Error::custom(
                    "duplicate YAML key or expanded memory budget exceeded",
                ));
            }
            *self.remaining -= key.len();
            let value = map.next_value_seed(Limited {
                remaining: self.remaining,
                depth: self.depth + 1,
            })?;
            values.insert(key, value);
        }
        Ok(Value::Object(values))
    }
}
/// Parse JSON-compatible YAML with duplicate-key, expanded-value and depth bounds.
/// Callers must bound source bytes before parsing; this also admits JSON profiles.
pub(crate) fn yaml(bytes: &[u8]) -> Result<Value> {
    let mut remaining = 32 * 1024 * 1024;
    Ok(Limited {
        remaining: &mut remaining,
        depth: 0,
    }
    .deserialize(serde_yaml::Deserializer::from_slice(bytes))?)
}

/// Validate portable rows with ingestion's record and external UUID-sort
/// budgets. No destination dataset or native storage identity is assigned.
pub(crate) struct SuiteValidation {
    ids: BufWriter<File>,
    scratch: tempfile::TempDir,
    quota: Quota,
    pub count: i32,
    files: Vec<SourceFile>,
}
/// Canonical UUID and task type pair, including the JSONL record delimiter.
fn discovery_row(case: &DatasetCase) -> Result<Vec<u8>> {
    ensure!(
        case.task_type.len() <= 256,
        "task type longer than 256 bytes"
    );
    let mut row = serde_json::to_vec(&(case.id, &case.task_type))?;
    row.push(b'\n');
    Ok(row)
}

impl SuiteValidation {
    pub fn new() -> Result<Self> {
        let scratch = tempfile::tempdir()?;
        Ok(Self {
            ids: BufWriter::new(File::create(scratch.path().join("ids"))?),
            scratch,
            quota: Quota { used: 0 },
            count: 0,
            files: Vec::new(),
        })
    }
    /// Resolve and account for one case. Return its typed value alongside the
    /// exact discovery row charged to the quota, even when no index is written.
    pub fn push(
        &mut self,
        source: Value,
        bindings: Vec<assets::Binding>,
    ) -> Result<(DatasetCase, Vec<u8>)> {
        ensure!(
            source.get("schema").and_then(Value::as_str) != Some("vigilo/dataset-upload/v1"),
            "unexpected upload header"
        );
        let case = CaseRecord::resolved(&source, &bindings)?;
        let record = CaseRecord {
            bindings,
            generated_id: source.get("id").is_none().then_some(case.id),
            case_ordinal: self.count,
            case_hash: identity::case_hash(&case)?,
            source,
        };
        let bytes = serde_json::to_vec(&record)?.len();
        // All UUIDs have the same encoded width. Only measure the header here.
        CaseSegmentBuilder::check_single(case.id, self.count, bytes, &FormatLimits::default())?;
        let row = discovery_row(&case)?;
        self.quota.add(bytes + 21 + row.len())?;
        self.ids.write_all(case.id.as_bytes())?;
        self.ids.write_all(&self.count.to_be_bytes())?;
        self.count = self.count.checked_add(1).context("case count overflow")?;
        Ok((case, row))
    }
    pub fn end_file(&mut self, path: &str) {
        self.files.push(SourceFile {
            origin: None,
            path: path.into(),
            end: self.count,
        });
    }
    pub fn finish(self) -> Result<()> {
        let Self {
            mut ids,
            scratch,
            mut quota,
            count,
            files,
        } = self;
        ids.flush()?;
        drop(ids);
        unique_ids(
            scratch.path(),
            count as usize,
            &mut quota,
            &CancellationToken::new(),
            &files,
            false,
        )
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    #[test]
    fn resolved_suite_case_matches_the_exact_discovery_row() -> Result<()> {
        let mut suite = SuiteValidation::new()?;
        let (case, row) = suite.push(
            json!({
                "task_type": "classification",
                "input": {"message":"Hello"},
                "expected": "private"
            }),
            vec![],
        )?;
        assert_eq!(case.id.to_string(), "970d6049-6d22-8926-88d1-22a3385f0ba0");
        assert_eq!(case.expected, Some(json!("private")));
        assert_eq!(
            row,
            format!("[\"{}\",\"classification\"]\n", case.id).as_bytes()
        );
        suite.end_file("sample.jsonl");
        suite.finish()
    }

    pub(super) fn prepare_text(bytes: &[u8], format: InputFormat) -> Result<Material> {
        let mut f = tempfile::NamedTempFile::new()?;
        f.write_all(bytes)?;
        prepare_sync(
            f.path(),
            format,
            FormatLimits::default(),
            &CancellationToken::new(),
            Root::Reader(None),
        )
    }
    fn jsonl(mut value: Value) -> Vec<u8> {
        let cases = value.as_object_mut().unwrap().remove("cases").unwrap();
        let mut bytes =
            serde_json::to_vec(&json!({"schema":"vigilo/dataset-upload/v1","fields":value}))
                .unwrap();
        bytes.push(b'\n');
        for case in cases.as_array().unwrap() {
            bytes.extend(serde_json::to_vec(case).unwrap());
            bytes.push(b'\n');
        }
        bytes
    }
    #[test]
    fn json_yaml_and_streaming_input_preserve_the_independent_identity_oracle() {
        let expected: Value = serde_json::from_str(include_str!(
            "../cli/commands/run/fixtures/dataset-identity.expected.json"
        ))
        .unwrap();
        let json = include_bytes!("../cli/commands/run/fixtures/dataset-identity.json");
        let yaml = include_bytes!("../cli/commands/run/fixtures/dataset-identity.yaml");
        let streaming = jsonl(serde_json::from_slice(json).unwrap());
        for (bytes, format) in [
            (json.as_slice(), InputFormat::Json),
            (yaml.as_slice(), InputFormat::Yaml),
            (streaming.as_slice(), InputFormat::Jsonl),
        ] {
            let (_, _, identity, ..) = prepare_text(bytes, format).unwrap();
            assert_eq!(
                identity.dataset_hash,
                expected["dataset_hash"].as_str().unwrap()
            );
            assert_eq!(
                identity.dataset_version_id.to_string(),
                expected["dataset_version_id"].as_str().unwrap()
            );
            assert_eq!(identity.case_count, 3);
        }
    }

    #[test]
    fn preparation_hashes_each_case_once_and_spools_exact_records() {
        use crate::contracts::case_storage::identity::CASE_HASH_COUNT;

        let json = include_bytes!("../cli/commands/run/fixtures/dataset-identity.json");
        let expected = include_bytes!("../../fixtures/examples/case-storage/cases.jsonl");
        let (_, records) =
            expected.split_at(expected.iter().position(|b| *b == b'\n').unwrap() + 1);
        let before = CASE_HASH_COUNT.get();
        let (file, _, identity, ..) = prepare_text(json, InputFormat::Json).unwrap();
        assert_eq!(std::fs::read(file.path()).unwrap(), records);
        assert_eq!(CASE_HASH_COUNT.get() - before, identity.case_count as usize);
        let path = file.path().to_owned();
        drop(file);
        assert!(!path.exists());
    }

    #[test]
    fn preparation_rejects_blank_task_type_before_spooling() {
        let mut input: Value = serde_json::from_slice(include_bytes!(
            "../cli/commands/run/fixtures/dataset-identity.json"
        ))
        .unwrap();
        input["cases"][1]["task_type"] = json!("  ");
        let error = prepare_text(&jsonl(input), InputFormat::Jsonl).unwrap_err();
        assert!(format!("{error:#}").contains("case task_type is empty"));
    }

    #[test]
    fn invalid_suffix_duplicate_ids_and_fields_fail_before_upload() {
        let value: Value = serde_json::from_slice(include_bytes!(
            "../cli/commands/run/fixtures/dataset-identity.json"
        ))
        .unwrap();
        let valid = jsonl(value.clone());
        let mut truncated = valid.clone();
        truncated.pop();
        assert!(prepare_text(&truncated, InputFormat::Jsonl).is_err());
        let mut suffix = valid.clone();
        suffix.extend(b"malformed\n");
        assert!(prepare_text(&suffix, InputFormat::Jsonl).is_err());
        let mut duplicate = value.clone();
        duplicate["cases"][2]["id"] = duplicate["cases"][0]["id"].clone();
        assert!(prepare_text(&jsonl(duplicate), InputFormat::Jsonl).is_err());
        let mut empty = value;
        empty["cases"] = json!([]);
        assert!(prepare_text(&jsonl(empty), InputFormat::Jsonl).is_err());
        assert!(
            prepare_text(
                b"{\"schema\":\"unknown\",\"fields\":{}}\n",
                InputFormat::Jsonl
            )
            .is_err()
        );
        assert!(
            prepare_text(
                b"{\"dataset_id\":1,\"dataset_id\":2,\"cases\":[]}",
                InputFormat::Json
            )
            .is_err()
        );
    }
    #[test]
    fn document_stops_after_the_first_excess_byte_and_rejects_deep_input() {
        let exact = std::io::repeat(b' ').take(DOCUMENT_CAP);
        assert_eq!(
            document(exact, "profile").unwrap().len() as u64,
            DOCUMENT_CAP
        );
        let mut oversized = std::io::repeat(b' ').take(DOCUMENT_CAP + 100);
        assert!(document(&mut oversized, "dataset").is_err());
        assert_eq!(oversized.limit(), 99);
        let deep = format!("{}0{}", "[".repeat(129), "]".repeat(129));
        assert!(strict_json(deep.as_bytes()).is_err());
        assert!(yaml(deep.as_bytes()).is_err());
    }
    #[test]
    fn bounded_line_and_yaml_expansion_are_fail_closed() {
        for input in [b"123456789\n".as_slice(), b"123", b"\n"] {
            assert!(line(&mut std::io::Cursor::new(input), 8).is_err());
        }
        assert_eq!(
            line(&mut std::io::Cursor::new(b"123\n"), 4).unwrap(),
            b"123\n"
        );
        assert!(yaml(b"x: 1\nx: 2\n").is_err());
        assert!(yaml(b"x: .nan\n").is_err());
        let text = format!(
            "a: &a '{}'\nb: &b [*a,*a,*a,*a,*a,*a,*a,*a,*a,*a]\nc: &c [*b,*b,*b,*b,*b,*b,*b,*b,*b,*b]\nd: [*c,*c,*c,*c,*c,*c,*c,*c,*c,*c]\n",
            "x".repeat(100_000)
        );
        assert!(yaml(text.as_bytes()).is_err());
        let mut q = Quota { used: SPOOL_CAP };
        assert!(q.add(1).is_err());
    }
    #[test]
    fn external_sort_detects_duplicates_across_runs_and_cleans_scratch() {
        for duplicate in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let count = 65537;
            let mut file = BufWriter::new(File::create(dir.path().join("ids")).unwrap());
            for i in 0..count {
                let n = if duplicate && i == count - 1 { 0 } else { i };
                file.write_all(&(n as u128).to_be_bytes()).unwrap();
                file.write_all(&(i as i32).to_be_bytes()).unwrap();
            }
            file.flush().unwrap();
            drop(file);
            let result = unique_ids(
                dir.path(),
                count,
                &mut Quota {
                    used: count as u64 * 20,
                },
                &CancellationToken::new(),
                &[],
                false,
            );
            assert_eq!(result.is_err(), duplicate);
        }
    }
    #[tokio::test]
    async fn cancellation_releases_preparation_admission() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(include_bytes!(
            "../cli/commands/run/fixtures/dataset-identity.json"
        ))
        .unwrap();
        let first = prepare(
            file.path().to_owned(),
            InputFormat::Json,
            FormatLimits::default(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(
            prepare(
                file.path().to_owned(),
                InputFormat::Json,
                FormatLimits::default(),
                &cancel
            )
            .await
            .is_err()
        );
        drop(first);
        prepare(
            file.path().to_owned(),
            InputFormat::Json,
            FormatLimits::default(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    }
}

#[cfg(test)]
mod file_tests {
    use std::fs;

    use serde_json::json;

    use super::*;

    fn local(path: &Path) -> Result<Material> {
        prepare_sync(
            path,
            InputFormat::Yaml,
            FormatLimits::default(),
            &CancellationToken::new(),
            Root::Manifest,
        )
    }
    #[test]
    fn ordered_files_pin_boundaries_without_changing_authored_data() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("manifest.yaml");
        let files = |names: &str| {
            fs::write(
                &path,
                format!(
                    "dataset_id: 018f1111-1111-7111-8111-111111111111\ncases:\n  files: [{names}]\n"
                ),
            )
        };
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        let row = |i| format!("{}\r\n", json!({"task_type":"test","input":i,"extra":true}));
        fs::write(&a, row(1))?;
        fs::write(&b, row(2) + &row(3))?;
        files("b, a")?;
        let (records, fields, first, ..) = local(&path)?;
        assert_eq!(
            fields
                .files
                .iter()
                .map(|f| (&*f.path, f.end))
                .collect::<Vec<_>>(),
            [("b", 2), ("a", 3)]
        );
        let data = fs::read_to_string(records.path())?;
        let rows = data
            .lines()
            .map(serde_json::from_str::<CaseRecord>)
            .collect::<Result<Vec<_>, _>>()?;
        for (r, i) in rows.iter().zip([2, 3, 1]) {
            assert_eq!(r.source["input"], i);
            assert!(r.source.get("id").is_none());
            assert_eq!(r.validate()?.id.get_version_num(), 8);
        }
        assert_eq!(fs::read_to_string(&a)?, row(1));
        files("a,b")?;
        assert_ne!(local(&path)?.2.dataset_version_id, first.dataset_version_id);
        fs::rename(&a, dir.path().join("c"))?;
        assert!(local(&path).is_err());
        files("b,c")?;
        let renamed = local(&path)?.2;
        assert_eq!(renamed.dataset_version_id, first.dataset_version_id);
        assert_eq!(renamed.dataset_hash, first.dataset_hash);
        assert_ne!(renamed.files_hash, first.files_hash);
        fs::write(&b, row(2) + &row(1))?;
        let err = format!("{:#}", local(&path).unwrap_err());
        assert!(err.contains("b:2") && err.contains("c:1"), "{err}");
        Ok(())
    }

    #[test]
    fn file_sources_reject_invalid_framing_aliases_and_implicit_authority() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("manifest");
        let a = dir.path().join("a");
        let spec = "cases: {files: [a]}";
        fs::write(&path, spec)?;
        for invalid in [
            "",
            "\n",
            "{}",
            "{}\n",
            "[]\n",
            "{\"task_type\":\"x\",\"input\":{\"a\":0,\"a\":1}}\n",
            "{\"task_type\":\"x\",\"input\":0}\ninvalid\n",
        ] {
            fs::write(&a, invalid)?;
            assert!(local(&path).is_err());
        }
        fs::write(&a, "{\"task_type\":\"x\",\"input\":0}\n")?;
        assert!(
            prepare_sync(
                &path,
                InputFormat::Yaml,
                FormatLimits::default(),
                &CancellationToken::new(),
                Root::Reader(None)
            )
            .is_err()
        );
        assert!(local(&path).is_ok());
        fs::hard_link(&a, dir.path().join("alias"))?;
        for names in ["[]", "[a,a]", "[a,alias]", "[../a]", "[/a]", "[a,missing]"] {
            fs::write(&path, format!("cases: {{files: {names}}}"))?;
            assert!(local(&path).is_err());
        }
        for spec in [
            "cases: {files: [a], bundled: []}",
            "cases: {files: [a], sources: []}",
        ] {
            fs::write(&path, spec)?;
            assert!(local(&path).is_err());
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&a, dir.path().join("sym"))?;
            fs::write(&path, "cases: {files: [sym]}")?;
            assert!(local(&path).is_err());
        }
        Ok(())
    }

    #[test]
    fn only_omission_requests_uuids_and_supplied_case_ids_skip_derivation() -> Result<()> {
        use crate::contracts::case_storage::identity::GENERATED_COUNT;
        let row = json!({"task_type":"test","input":1});
        let mut value = json!({"cases":[row]});
        let parse =
            |v: &Value| super::tests::prepare_text(&serde_json::to_vec(v)?, InputFormat::Json);
        GENERATED_COUNT.set(0);
        let (records, fields, first, ..) = parse(&value)?;
        assert_eq!(GENERATED_COUNT.get(), 1);
        assert_eq!(fields.generated_id, Some(first.dataset_id));
        assert_eq!(first.dataset_id.get_version_num(), 7);
        assert_ne!(parse(&value)?.2.dataset_id, first.dataset_id);
        let record: CaseRecord = serde_json::from_reader(records.reopen()?)?;
        value["dataset_id"] = json!(first.dataset_id);
        value["cases"][0]["id"] = json!(record.generated_id);
        GENERATED_COUNT.set(0);
        let resolved = parse(&value)?.2;
        assert_eq!(GENERATED_COUNT.get(), 0);
        assert_eq!(first.dataset_version_id, resolved.dataset_version_id);
        assert_ne!(first.dataset_hash, resolved.dataset_hash);
        for id in [Value::Null, json!("bad"), json!(uuid::Uuid::nil())] {
            let mut bad = value.clone();
            bad["dataset_id"] = id.clone();
            assert!(parse(&bad).is_err());
            let mut bad = value.clone();
            bad["cases"][0]["id"] = id;
            assert!(parse(&bad).is_err());
        }
        Ok(())
    }
}
