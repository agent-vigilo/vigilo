//! One open source at a time. CLI paths are relative to an admitted manifest
//! directory. Reader callers supply their own authority and never inherit a root
//! from the temporary manifest spool.
use std::{
    collections::BTreeSet,
    io::{
        BufReader,
        Read,
    },
    path::Path,
    sync::Arc,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use cap_fs_ext::{
    DirExt,
    FollowSymlinks,
    MetadataExt,
    OpenOptionsFollowExt,
};
use cap_std::fs::{
    Dir,
    OpenOptions,
};
use serde_json::Value;

use crate::contracts::case_storage::{
    BundledOrigin,
    SourceFile,
    assets::AssetLimits,
    strict_json,
    validate_source_path,
};

/// Trusted, caller-scoped source provider. Called on a blocking thread with a
/// validated logical path. Enforce origin containment, reject aliases and
/// impose a read deadline on remote streams. No ambient fallback is used.
pub trait CaseFiles: Send + Sync {
    fn open(&self, path: &str) -> std::io::Result<Box<dyn Read + Send>>;
}

#[derive(Clone)]
pub(crate) enum Root {
    Manifest,
    Reader(Option<Arc<dyn CaseFiles>>),
    Registry(
        Arc<Root>,
        Arc<crate::operations::evaluators::EvaluatorClient>,
    ),
    Bundle(String, Arc<dyn CaseFiles>),
}
impl Root {
    pub fn origin(&self) -> &str {
        match self {
            Self::Bundle(id, _) => id,
            _ => "",
        }
    }
    pub fn registry(self, client: Option<crate::operations::evaluators::EvaluatorClient>) -> Self {
        match client {
            Some(c) => Self::Registry(Arc::new(self), Arc::new(c)),
            None => self,
        }
    }
}
pub(crate) enum Opener {
    Local(Dir, BTreeSet<(u64, u64)>),
    Host(Arc<dyn CaseFiles>),
}
impl Opener {
    pub(crate) fn new(root: Root, manifest: &Path) -> Result<Self> {
        Ok(match root {
            Root::Registry(local, _) => return Self::new((*local).clone(), manifest),
            Root::Bundle(_, files) => Opener::Host(files),
            Root::Manifest => {
                let parent = manifest
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                Opener::Local(
                    Dir::open_ambient_dir(parent, cap_std::ambient_authority())?,
                    BTreeSet::new(),
                )
            }
            Root::Reader(files) => Opener::Host(
                files.context("case files and assets require an explicit source provider")?,
            ),
        })
    }

    pub(crate) fn open(&mut self, path: &str) -> Result<Box<dyn Read + Send>> {
        self.read(path, true)
    }
    pub(crate) fn read(&mut self, path: &str, check_alias: bool) -> Result<Box<dyn Read + Send>> {
        match self {
            Self::Host(files) => Ok(files.open(path)?),
            Self::Local(root, seen) => {
                let mut dir = root.try_clone()?;
                let mut parts = path.split('/').peekable();
                while let Some(part) = parts.next() {
                    if parts.peek().is_some() {
                        dir = dir.open_dir_nofollow(part)?;
                        continue;
                    }
                    ensure!(
                        dir.symlink_metadata(part)?.is_file(),
                        "expected a regular case file"
                    );
                    let mut options = OpenOptions::new();
                    options.read(true).follow(FollowSymlinks::No);
                    let file = dir.open_with(part, &options)?;
                    let meta = file.metadata()?;
                    ensure!(
                        meta.is_file() && (!check_alias || seen.insert((meta.dev(), meta.ino()))),
                        "not a unique regular case file"
                    );
                    return Ok(Box::new(file));
                }
                anyhow::bail!("missing case file")
            }
        }
    }
}

pub(super) struct Rows {
    paths: std::vec::IntoIter<(String, Option<BundledOrigin>, Root)>,
    local: Option<Opener>,
    pub active: Root,
    current: Option<BufReader<Box<dyn Read + Send>>>,
    pub ranges: Vec<SourceFile>,
    pub line: u64,
}
impl Rows {
    pub fn new(
        value: Value,
        root: Root,
        manifest: &Path,
        assets: AssetLimits,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<Self> {
        let mut value = value
            .as_object()
            .context("expected case selection")?
            .clone();
        let mut paths = Vec::new();
        let mut local = None;
        if let Some(files) = value.remove("files") {
            let files: Vec<String> =
                serde_json::from_value(files).context("expected cases.files")?;
            ensure!(
                (1..=4096).contains(&files.len()),
                "cases.files requires 1 to 4096 paths"
            );
            let mut seen = BTreeSet::new();
            for (i, path) in files.into_iter().enumerate() {
                validate_source_path(&path).with_context(|| format!("cases.files[{i}]"))?;
                ensure!(seen.insert(path.clone()), "duplicate case file {path}");
                paths.push((path, None, root.clone()));
            }
            local = Some(Opener::new(root.clone(), manifest)?);
        }
        let bundled = value.remove("bundled");
        ensure!(value.is_empty(), "unknown cases field");
        if let Some(entries) = bundled {
            let Root::Registry(_, registry) = &root else {
                anyhow::bail!("cases.bundled requires evaluator registry access")
            };
            let selected = registry.bundled_files(entries, assets, cancel)?;
            ensure!(paths.len() + selected.len() <= 4096, "too many case files");
            for (path, pin, provider) in selected {
                let source = Root::Bundle(pin.evaluator.clone(), provider);
                paths.push((path, Some(pin), source));
            }
        }
        ensure!(!paths.is_empty(), "expected cases.files or cases.bundled");
        Ok(Self {
            paths: paths.into_iter(),
            local,
            active: root,
            current: None,
            ranges: Vec::new(),
            line: 0,
        })
    }
    pub fn next(&mut self, cap: usize, total: &mut u64) -> Result<Option<Value>> {
        loop {
            if self.current.is_none() {
                let Some((path, origin, root)) = self.paths.next() else {
                    return Ok(None);
                };
                self.active = root;
                let reader = match &self.active {
                    Root::Bundle(_, provider) => provider.open(&path).map_err(anyhow::Error::from),
                    _ => self
                        .local
                        .as_mut()
                        .context("missing local authority")?
                        .open(&path),
                }
                .with_context(|| format!("opening case file {path}"))?;
                self.current = Some(BufReader::new(reader));
                self.line = 0;
                let end = self.ranges.last().map_or(0, |f| f.end);
                self.ranges.push(SourceFile { path, origin, end });
            }
            let file = self.ranges.last_mut().expect("active file");
            let raw = super::input::line(self.current.as_mut().unwrap(), cap)
                .with_context(|| format!("{}:{}", file.path, self.line + 1))?;
            if raw.is_empty() {
                ensure!(self.line > 0, "empty case file {}", file.path);
                self.current = None;
                continue;
            }
            *total = total
                .checked_add(raw.len() as u64)
                .context("source byte overflow")?;
            ensure!(
                *total <= super::input::SOURCE_CAP,
                "dataset source exceeds 8 GiB"
            );
            self.line += 1;
            file.end = file.end.checked_add(1).context("case count overflow")?;
            let value =
                strict_json(&raw).with_context(|| format!("{}:{}", file.path, self.line))?;
            ensure!(
                value.get("schema").and_then(Value::as_str) != Some("vigilo/dataset-upload/v1"),
                "{}:{}: unexpected upload header",
                file.path,
                self.line
            );
            return Ok(Some(value));
        }
    }
}
