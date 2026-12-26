//! Local collection discovery. Read selected sources in declaration order,
//! validate duplicates across the complete selection and retain only one page.
//! A cursor binds the selection, file contents and resolved asset fingerprints.

use std::{
    io::BufReader,
    path::Path,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde_json::{
    Value,
    json,
};
use tokio_util::sync::CancellationToken;

use crate::{
    contracts::case_storage::{
        assets::AssetLimits,
        strict_json,
    },
    dataset_ingestion::{
        PreparedAssets,
        input::{
            self,
            SuiteValidation,
        },
        sources::{
            Opener,
            Root,
        },
    },
    evaluator_companions,
    evaluator_package::{
        self,
        companions::Declarations,
    },
};

pub(super) fn list(
    root: &Path,
    decl: &Declarations,
    selection: Option<&str>,
    limit: u32,
    cursor: Option<&str>,
) -> Result<Value> {
    evaluator_companions::validate_declarations(decl, &Default::default())?;
    let start = match cursor {
        None => 0,
        Some(value) => value
            .get(..8)
            .and_then(|v| i32::from_str_radix(v, 16).ok())
            .filter(|n| *n > 0 && value.len() == 72)
            .context("invalid local collection cursor")?,
    };
    let path = root.join(evaluator_package::MANIFEST);
    let mut opener = Opener::new(Root::Manifest, &path)?;
    let mut assets = PreparedAssets::default();
    let cancel = CancellationToken::new();
    let mut suite = SuiteValidation::new()?;
    let mut total = 0u64;
    let mut items = Vec::new();
    let mut scope = blake3::Hasher::new();
    scope.update(&serde_json::to_vec(&selection)?);
    for collection in &decl.collections {
        if selection.is_some_and(|name| name != collection.name) {
            continue;
        }
        for file in &collection.files {
            scope.update(&serde_json::to_vec(&(&collection.name, file))?);
            let mut reader =
                BufReader::new(opener.open(file).with_context(|| format!("open {file}"))?);
            let mut line = 0;
            loop {
                let raw = input::line(&mut reader, input::DOCUMENT_CAP as usize)
                    .with_context(|| format!("{file}:{}", line + 1))?;
                if raw.is_empty() {
                    break;
                }
                line += 1;
                total += raw.len() as u64;
                ensure!(total <= input::SOURCE_CAP, "case source exceeds 8 GiB");
                let location = || format!("{file}:{line}");
                let source = strict_json(&raw).with_context(location)?;
                let bindings = assets
                    .resolve(
                        &source,
                        &Root::Manifest,
                        &path,
                        AssetLimits::default(),
                        &cancel,
                    )
                    .with_context(location)?;
                scope.update(&raw);
                for binding in &bindings {
                    scope.update(binding.file.blake3.as_bytes());
                }
                let (case, _) = suite.push(source, bindings).with_context(location)?;
                if suite.count > start && items.len() < limit as usize {
                    items.push(json!({"collection":collection.name,"file":file,"line":line,"id":case.id,"task_type":case.task_type}));
                }
            }
            ensure!(line > 0, "empty case file {file}");
            suite.end_file(file);
        }
    }
    let count = suite.count;
    ensure!(count > 0, "unknown or empty collection");
    suite.finish()?;
    let encode = |position: i32| {
        format!(
            "{position:08x}{}",
            scope
                .clone()
                .update(&position.to_be_bytes())
                .finalize()
                .to_hex()
        )
    };
    if let Some(cursor) = cursor {
        ensure!(
            start < count && cursor == encode(start),
            "invalid or stale local collection cursor"
        );
    }
    let end = start + items.len() as i32;
    let next = (end < count).then(|| encode(end));
    Ok(json!({"items":items,"next":next}))
}
