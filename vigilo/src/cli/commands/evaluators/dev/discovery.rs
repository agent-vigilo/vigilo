//! Shared collection traversal for listing and local execution. Read selected sources in declaration order,
//! validate duplicates across the complete selection and retain only one page.
//! A cursor binds the selection, file contents and resolved asset fingerprints.

use std::{
    collections::BTreeSet,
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

pub(super) enum Mode<'a, 'b> {
    List { limit: u32, cursor: Option<&'a str> },
    Run(&'a mut super::fixtures::Runner<'b>),
}

pub(super) async fn scan(
    root: &Path,
    decl: &Declarations,
    selection: Option<&str>,
    mut mode: Mode<'_, '_>,
) -> Result<Value> {
    let docs = evaluator_package::Files::new();
    let layout = evaluator_companions::CollectionPaths::source(decl, &docs)?;
    let mut tasks = BTreeSet::new();
    let (limit, cursor) = match &mode {
        Mode::List { limit, cursor } => (*limit, *cursor),
        Mode::Run(_) => (0, None),
    };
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
        if let Mode::Run(runner) = &mut mode {
            runner.begin(&collection.name)?;
        }
        for file in &collection.files {
            match &mut mode {
                Mode::Run(runner) => runner.source(file, 1),
                Mode::List { .. } => {
                    scope.update(&serde_json::to_vec(&(&collection.name, file))?);
                }
            }
            let mut reader =
                BufReader::new(opener.open(file).with_context(|| format!("open {file}"))?);
            let mut line = 0;
            loop {
                if line > 0
                    && let Mode::Run(runner) = &mut mode
                {
                    runner.source(file, line + 1);
                }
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
                    .resolve_checked(
                        &source,
                        &Root::Manifest,
                        &path,
                        AssetLimits::default(),
                        &cancel,
                        |path| layout.asset(path),
                    )
                    .with_context(location)?;
                let mut resolve_case = |source, bindings| -> Result<_> {
                    let (case, _) = suite.push(source, bindings)?;
                    evaluator_companions::record_task(&mut tasks, &case.task_type)?;
                    Ok(case)
                };
                match &mut mode {
                    Mode::List { .. } => {
                        scope.update(&raw);
                        for binding in &bindings {
                            scope.update(binding.file.blake3.as_bytes());
                        }
                        let case = resolve_case(source, bindings).with_context(location)?;
                        if suite.count > start && items.len() < limit as usize {
                            items.push(json!({"collection":collection.name,"file":file,"line":line,"id":case.id,"task_type":case.task_type}));
                        }
                    }
                    Mode::Run(runner) => {
                        let paths = source["assets"].clone();
                        let case = resolve_case(source, bindings.clone()).with_context(location)?;
                        runner.run(case, paths, bindings, &assets).await?;
                    }
                }
            }
            ensure!(line > 0, "empty case file {file}");
            suite.end_file(file);
        }
        if let Mode::Run(runner) = &mut mode {
            runner.end()?;
        }
    }
    let count = suite.count;
    ensure!(count > 0, "unknown or empty collection");
    suite.finish()?;
    if matches!(mode, Mode::Run(_)) {
        return Ok(Value::Null);
    }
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
