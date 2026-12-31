//! Materialize one complete suite under the private export root. The decoded
//! archive authenticates the inventory. Only that inventory can name volumes.
//! Replay before publication checks the packing recipe and official index.
use std::{
    path::Path,
    time::Duration,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio::fs::File;

use super::{
    super::{
        PackageObject,
        registry::{
            OBJECT_PAGE,
            transient,
        },
    },
    EvaluatorClient,
    Receipt,
    RegistryBinding,
    registry::Pages,
};
use crate::{
    core_evaluators::OfficialMember,
    evaluator_companions::{
        self,
        Member,
        TransferLimits,
        VerifiedSuite,
    },
    evaluator_package::{
        Files,
        companions::Summary,
    },
};

pub(super) struct Suite {
    pub summary: Summary,
    pub files: Files,
}

async fn create(path: &Path) -> Result<File> {
    Ok(File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
        .await?)
}

/// Retry only transient failures and discard every partial attempt.
pub(super) async fn copy_object(
    store: &RegistryBinding,
    pin: &PackageObject,
    path: &Path,
    limits: TransferLimits,
) -> Result<File> {
    use tokio::io::AsyncSeekExt;
    pin.revision.validate()?;
    let mut file = create(path).await?;
    for attempt in 0..limits.attempts {
        match store.copy_pinned(pin, &mut file, limits).await {
            Ok(()) => return Ok(file),
            Err(e) if attempt + 1 < limits.attempts && transient(&e) => {
                file.set_len(0).await?;
                file.rewind().await?;
                tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
            }
            Err(e) => return Err(e),
        }
    }
    anyhow::bail!("registry transfer attempts exhausted")
}

fn validate_pin(row: &Receipt, i: usize, member: &Member, pin: &PackageObject) -> Result<()> {
    let key = format!(
        "evaluators/v1/{}/attempts/{}/{}/cases/{i:05}",
        row.binding,
        row.registry,
        row.stage.context("missing local stage")?
    );
    let media = if i == 0 {
        "application/x-ndjson"
    } else if member.name.ends_with(".gz") {
        "application/gzip"
    } else {
        "application/x-tar"
    };
    ensure!(
        pin.key == key
            && pin.bytes == member.bytes
            && pin.media_type == media
            && pin.blake3 == member.digest.to_hex().as_str(),
        "companion receipt differs from selected release"
    );
    Ok(())
}

impl Suite {
    pub(super) async fn export(
        self,
        client: &EvaluatorClient,
        row: &Receipt,
        path: &Path,
        official: Option<OfficialMember>,
        pages: &mut Pages,
    ) -> Result<()> {
        let options = &client.runtime.options;
        let limits = options.companions;
        let assets = options.assets;
        let dir = evaluator_companions::sidecar(path)?;
        tokio::fs::create_dir(&dir).await?;
        tokio::fs::create_dir(dir.join("volumes")).await?;
        walk(
            client,
            row,
            &self.summary,
            &dir,
            Mode::Export(official.as_ref()),
            pages,
        )
        .await?;
        let permit = client.runtime.prepare.clone().acquire_owned().await?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let verified =
                VerifiedSuite::prepare(&dir, &self.summary, &self.files, limits, assets)?;
            if let Some(pins) = official {
                pins.verify_replay(&verified.summary, &verified.members, verified.index)?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}

#[derive(Clone, Copy)]
enum Mode<'a> {
    Export(Option<&'a OfficialMember>),
    Confirm { reused: bool },
}

/// For a fresh installation the registry just verified the uploaded volumes.
/// Replay also reads their pinned revisions. Keep only one volume on disk.
pub(super) async fn check_installed(
    client: &EvaluatorClient,
    row: &Receipt,
    summary: &Summary,
    reused: bool,
    pages: &mut Pages,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    tokio::fs::create_dir(dir.path().join("volumes")).await?;
    walk(
        client,
        row,
        summary,
        dir.path(),
        Mode::Confirm { reused },
        pages,
    )
    .await
}

async fn walk(
    client: &EvaluatorClient,
    row: &Receipt,
    summary: &Summary,
    dir: &Path,
    mode: Mode<'_>,
    pages: &mut Pages,
) -> Result<()> {
    let options = &client.runtime.options;
    let limits = options.companions;
    let assets = options.assets;
    let store = client.runtime.registry_storage().await?;
    let commitments = &row.cases.as_ref().context("missing suite commitments")?.0;

    ensure!(
        commitments.matches(summary),
        "archive and release case commitments differ"
    );
    summary.validate(limits.inventory_bytes.min(limits.total_bytes))?;
    let offline = if let (Mode::Export(Some(pins)), None) = (mode, row.stage) {
        let pins = pins.external()?;
        pins.check_summary(summary)?;
        Some((
            pins,
            options
                .official_case_directory
                .as_deref()
                .context("official export requires an offline case directory")?,
        ))
    } else {
        None
    };
    let mut members = vec![Member {
        name: "inventory.jsonl".into(),
        bytes: summary.inventory_bytes,
        digest: blake3::Hash::from_hex(&summary.inventory_blake3)?,
    }];
    let mut receipts = Vec::new();
    let mut i = 0;
    while i < members.len() {
        let member = &members[i];
        let dest = dir.join(&member.name);
        if let Some((pins, source)) = offline {
            let mut file = create(&dest).await?;
            pins.export_member(source, i, member, &mut file, limits.transfer)
                .await?;
        } else {
            if i.is_multiple_of(OBJECT_PAGE) {
                receipts = pages
                    .next(
                        client,
                        row.stage.context("missing local stage")?,
                        i / OBJECT_PAGE,
                    )
                    .await?;
            }
            let pin = receipts
                .get(i % OBJECT_PAGE)
                .context("missing companion receipt")?;
            validate_pin(row, i, member, pin)?;
            pin.revision.validate()?;
            if i == 0 || !matches!(mode, Mode::Confirm { reused: false }) {
                copy_object(store, pin, &dest, limits.transfer).await?;
                if matches!(mode, Mode::Confirm { .. }) && i != 0 {
                    tokio::fs::remove_file(&dest).await?;
                }
            }
        }
        if i == 0 {
            let summary = summary.clone();
            let root = dir.to_owned();
            let permit = client.runtime.prepare.clone().acquire_owned().await?;
            let volumes = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                evaluator_companions::volume_members(&root, &summary, limits, assets)
            })
            .await??;
            members.extend(volumes);
        }
        if offline.is_none() && i.is_multiple_of(OBJECT_PAGE) {
            ensure!(
                receipts.len() == (members.len() - i).min(OBJECT_PAGE),
                "incomplete or surplus companion receipt page"
            );
        }
        i += 1;
    }
    Ok(())
}
