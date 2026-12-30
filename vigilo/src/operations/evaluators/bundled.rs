//! Resolve a dataset's explicit selections once under the registry caller.
//! SQL returns immutable references only. The admitted blocking dataset scan
//! stages bytes after releasing the connection, never on an async executor.
use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fs::File,
    sync::Arc,
    time::Duration,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio_util::sync::CancellationToken;

use super::{
    EvaluatorClient,
    EvaluatorId,
    Json,
    Summary,
    bounded,
};
use crate::{
    contracts::case_storage::{
        BundledOrigin,
        assets::AssetLimits,
    },
    dataset_ingestion::sources::CaseFiles,
    evaluator_companions::{
        TransferLimits,
        selection,
    },
    operations::evaluators::{
        EvaluatorSelector,
        PackageObject,
        PublicationId,
    },
};

type InputFile = (String, BundledOrigin, Arc<dyn CaseFiles>);
type Request = Vec<(String, Option<Vec<String>>)>;
fn requests(value: serde_json::Value) -> Result<Request> {
    let entries = value.as_array().context("cases.bundled must be a list")?;
    ensure!(
        (1..=256).contains(&entries.len()),
        "expected 1 to 256 bundled selections"
    );
    let mut requested = Vec::new();
    let mut seen = BTreeMap::<String, BTreeSet<String>>::new();
    for e in entries {
        let mut obj = e.as_object().context("expected bundled selection")?.clone();
        let raw = obj.remove("evaluator").context("missing evaluator")?;
        let raw = raw.as_str().context("invalid evaluator")?;
        let parsed = EvaluatorSelector::parse(raw)?;
        ensure!(
            parsed.reference().len() <= 512,
            "expected exact bundled evaluator version"
        );
        let id = parsed.to_string();
        let names = obj
            .remove("collections")
            .map(serde_json::from_value::<Vec<String>>)
            .transpose()?;
        ensure!(obj.is_empty(), "unknown bundled selection field");
        let existing = seen.entry(id.clone()).or_default();
        ensure!(
            !existing.contains("") && (names.is_some() || existing.is_empty()),
            "repeated whole release selection"
        );
        match &names {
            Some(names) => {
                ensure!(
                    (1..=64).contains(&names.len()),
                    "expected 1 to 64 collections"
                );
                for n in names {
                    crate::evaluator_package::companions::collection(n, None)?;
                    ensure!(
                        existing.insert(n.clone()),
                        "duplicate collection {id} [{n}]"
                    );
                }
            }
            None => {
                existing.insert(String::new());
            }
        }
        requested.push((id, names));
    }
    ensure!(seen.len() <= 64, "too many bundled releases");
    Ok(requested)
}

enum Content {
    Local(String, Vec<PackageObject>),
    Official(crate::core_evaluators::Companions),
}
struct Plan {
    summary: Summary,
    publication_id: PublicationId,
    archive_blake3: String,
    content: Content,
}
fn retryable(error: &anyhow::Error) -> bool {
    super::super::registry::transient(error)
        || error.downcast_ref::<reqwest::Error>().is_some_and(|e| {
            e.is_timeout()
                || e.is_connect()
                || e.status()
                    .is_some_and(|s| s.is_server_error() || s.as_u16() == 429)
        })
}
impl EvaluatorClient {
    pub(crate) fn source_caller(&self) -> Option<super::UserContext> {
        self.caller
    }

    async fn content(&self, id: &EvaluatorId) -> Result<Plan> {
        self.suite_permissions().await?;
        const RECEIPTS: &str = "SELECT page,items FROM evaluator_suite_pages
            WHERE attempt_id=$1 AND kind='objects' ORDER BY page LIMIT 514";
        let (r, objects) = bounded(async {
            let mut c = self.connection().await?;
            let r = self.resolve_collection_release(&mut c, id).await?;
            let mut objects = vec![];
            if r.official.is_none() {
                let pages = sqlx::query_as::<_, (i32, Json<Vec<PackageObject>>)>(RECEIPTS)
                    .bind(r.id)
                    .fetch_all(&mut *c)
                    .await?;
                for (i, (p, Json(items))) in pages.into_iter().enumerate() {
                    ensure!(
                        p as usize == i && objects.len() == i * 16 && items.len() <= 16,
                        "incomplete suite receipts"
                    );
                    objects.extend(items);
                }
                ensure!(
                    (2..=8193).contains(&objects.len()),
                    "incomplete suite receipts"
                );
            }
            c.finish().await?;
            Ok((r, objects))
        })
        .await?;
        let summary = r.summary.context("evaluator has no bundled cases")?;
        if let Some(w) = r.release.warning {
            tracing::warn!("{w}");
        }
        let content = match r.official {
            Some(pin) => Content::Official(
                self.official_cases(id, &pin, &r.release.archive_blake3)
                    .await?,
            ),
            None => Content::Local(r.binding, objects),
        };
        Ok(Plan {
            summary,
            content,
            publication_id: r.release.publication_id,
            archive_blake3: r.release.archive_blake3,
        })
    }

    async fn fetch_member(
        &self,
        content: &Content,
        i: usize,
        bytes: u64,
        digest: &str,
        transfer: TransferLimits,
    ) -> Result<File> {
        for attempt in 0..transfer.attempts {
            match self.copy_member(content, i, bytes, digest, transfer).await {
                Err(error) if attempt + 1 < transfer.attempts && retryable(&error) => {
                    tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
                }
                result => return result,
            }
        }
        anyhow::bail!("companion retrieval attempts exhausted")
    }
    async fn copy_member(
        &self,
        content: &Content,
        i: usize,
        bytes: u64,
        digest: &str,
        transfer: TransferLimits,
    ) -> Result<File> {
        let mut file = tokio::fs::File::from_std(tempfile::tempfile()?);
        match content {
            Content::Local(binding, objects) => {
                let pin = objects.get(i).context("missing companion receipt")?;
                let store = self.runtime.registry_storage().await?;
                ensure!(
                    binding == store.storage_hash() && pin.bytes == bytes && pin.blake3 == digest,
                    "companion binding or identity mismatch"
                );
                let transport = store.transport().await?;
                let (hash, _) = tokio::time::timeout(
                    Duration::from_secs(transfer.request_seconds),
                    transport.registry_copy_with(
                        &pin.key,
                        bytes,
                        Some(&pin.revision),
                        &mut file,
                        Some((
                            transfer.buffer_bytes,
                            Duration::from_secs(transfer.idle_seconds),
                        )),
                    ),
                )
                .await??;
                ensure!(
                    hash.to_hex().as_str() == digest,
                    "companion digest mismatch"
                );
            }
            Content::Official(source) => {
                source.fetch(i, bytes, digest, &mut file, transfer).await?
            }
        }
        Ok(file.into_std().await)
    }
    pub(super) async fn official_cases(
        &self,
        id: &EvaluatorId,
        pin: &str,
        archive: &str,
    ) -> Result<crate::core_evaluators::Companions> {
        let signed = self
            .official_publication_manifest(id)
            .await?
            .context("missing official manifest")?;
        crate::core_evaluators::Companions::new(
            &signed.manifest,
            pin,
            id,
            archive,
            self.runtime.options.official_case_directory.clone(),
        )
    }
    pub(crate) fn bundled_files(
        &self,
        value: serde_json::Value,
        assets: AssetLimits,
        cancel: &CancellationToken,
    ) -> Result<Vec<InputFile>> {
        let requests = requests(value)?;
        let handle = tokio::runtime::Handle::current();
        // Preserve selection positions, including interleaved selections
        // from one release. Drop its receipts before opening the next.
        let mut grouped = BTreeMap::<String, Vec<_>>::new();
        for (position, (id, names)) in requests.into_iter().enumerate() {
            grouped.entry(id).or_default().push((position, names));
        }
        let selectors = grouped
            .keys()
            .map(|s| EvaluatorSelector::parse(s))
            .collect::<Result<Vec<_>>>()?;
        let ids = handle.block_on(async {
            tokio::select! {
                biased;
                _=cancel.cancelled()=>anyhow::bail!("dataset preparation cancelled"),
                result=self.resolve_selectors(&selectors)=>Ok::<_,anyhow::Error>(result?),
            }
        })?;
        let mut by_release = BTreeMap::<String, Vec<_>>::new();
        for (id, groups) in ids.into_iter().zip(grouped.into_values()) {
            by_release.entry(id.to_string()).or_default().extend(groups);
        }
        let limits = self.runtime.options.companions;
        let mut budget = selection::Budget::default();
        let mut ordered = BTreeMap::new();
        let mut count = 0;
        for (id, groups) in by_release {
            let key = EvaluatorId::parse(&id)?;
            let plan = handle.block_on(async {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => anyhow::bail!("dataset preparation cancelled"),
                    result = self.content(&key) => result,
                }
            })?;
            let mut names = Vec::new();
            let mut positions = Vec::new();
            for (position, chosen) in groups {
                let chosen = chosen.unwrap_or_else(|| {
                    plan.summary
                        .collections
                        .iter()
                        .map(|c| c.name.clone())
                        .collect()
                });
                count += chosen.len();
                ensure!(count <= 256, "too many selected collections");
                for (i, name) in chosen.into_iter().enumerate() {
                    positions.push((position, i));
                    names.push(name);
                }
            }
            ensure!(
                names.iter().collect::<BTreeSet<_>>().len() == names.len(),
                "duplicate resolved collection"
            );
            let mut selected=selection::read(
                &plan.summary,&names,limits,assets,&mut budget,
                |i,bytes,digest|{
                    handle.block_on(async{
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => anyhow::bail!("dataset preparation cancelled"),
                            result = self.fetch_member(&plan.content,i,bytes,digest,limits.transfer) => result,
                        }
                    })
                },
            ).with_context(||format!("stage selected collections from {id}"))?;
            for (position, name) in positions.into_iter().zip(names) {
                let paths = selected
                    .files
                    .remove(&name)
                    .context("missing selected collection")?;
                let pin = BundledOrigin {
                    evaluator: id.clone(),
                    collection: name,
                    publication_id: plan.publication_id,
                    archive_blake3: plan.archive_blake3.clone(),
                };
                ordered.insert(position, (pin, paths, selected.provider.clone()));
            }
        }
        let mut files = vec![];
        for (pin, paths, provider) in ordered.into_values() {
            files.extend(
                paths
                    .into_iter()
                    .map(|path| (path, pin.clone(), provider.clone())),
            );
        }
        Ok(files)
    }
}
#[test]
fn selector_bundled_sources_distinguish_pins_and_reject_duplicate_collections() {
    use serde_json::json;
    let bare = "vigilo/a:1.0.0";
    let a = format!("{bare}@v1:{}", "ab".repeat(32));
    let b = format!("{bare}@v1:{}", "cd".repeat(32));
    let pair = |other: &str| json!([{"evaluator":a,"collections":["one"]},{"evaluator":other,"collections":["one"]}]);
    assert!(requests(pair(&a)).is_err());
    assert!(requests(json!([{"evaluator":bare,"publication_id":null}])).is_err());
    assert!(requests(json!([{"evaluator":format!("{bare}@v1:bad")}])).is_err());
    assert!(
        requests(pair(&b)).is_ok(),
        "different pinned publications share a bare reference"
    );
}

#[test]
fn invalid_selections_fail_before_resolution() {
    use serde_json::json;
    let id = "vigilo/a:1.0.0";
    for v in [
        json!(null),
        json!([]),
        json!([id]),
        json!([{"evaluator":id,"collections":null}]),
        json!([{"evaluator":id,"collections":[]}]),
        json!([{"evaluator":id,"collections":["one","one"]}]),
        json!([{"evaluator":id},{"evaluator":id,"collections":["one"]}]),
        json!([{"evaluator":id,"extra":true}]),
        json!([{"evaluator":"vigilo/a:latest"}]),
    ] {
        assert!(requests(v.clone()).is_err(), "{v}");
    }
    assert_eq!(
        requests(
            json!([{"evaluator":id,"collections":["one"]},{"evaluator":id,"collections":["two"]}])
        )
        .unwrap()
        .len(),
        2
    );
}
