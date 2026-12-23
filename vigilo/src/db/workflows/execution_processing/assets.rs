//! Resolve the attempt's file union once, then narrow it before handing any
//! bytes to HTTP or a Wasm store. Unavailable requirements yield no grants
//! for that evaluator. The adapter reports the error before calling evaluate.
use std::{
    collections::BTreeMap,
    sync::Arc,
};

use tokio_util::sync::CancellationToken;

use super::{
    Context,
    EvaluatorBinding,
    RunEvaluatorCatalog,
    get_or_load_component,
};
use crate::{
    agent_client,
    case_reader::media,
    contracts::evaluator::Asset,
};

#[derive(Default)]
pub(super) struct Grants {
    pub agent: Option<Arc<dyn agent_client::files::Assets>>,
    pub evaluators: BTreeMap<String, Vec<Asset>>,
}

pub(super) async fn prepare(
    context: &Context,
    pinned: &media::Pinned,
    harness: &vigilo::invocation::profile::Harness,
    catalog: &RunEvaluatorCatalog,
    evaluators: &[EvaluatorBinding],
    cancel: &CancellationToken,
) -> anyhow::Result<Grants> {
    let bindings = pinned.bindings();
    let agent = media::selection(harness, bindings)?;
    let mut union = agent.clone();
    let mut needed = BTreeMap::new();
    for evaluator in evaluators {
        let id = &evaluator.evaluator_ref;
        let entry = catalog
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("missing pinned evaluator"))?;
        let component = get_or_load_component(context, id, entry).await?;
        let requirements = component.asset_requirements(context.wasm().await?).await?;
        if requirements.is_empty() {
            continue;
        }
        let matches = requirements
            .iter()
            .map(|r| {
                bindings.iter().find(|b| {
                    b.role == r.role.as_str()
                        && b.name == r.name
                        && b.media_type.eq_ignore_ascii_case(&r.media_type)
                })
            })
            .collect::<Option<Vec<_>>>();
        if let Some(matches) = matches {
            for binding in matches {
                let key = (binding.role.as_str(), binding.name.as_str());
                if !union.contains(&key) {
                    union.push(key);
                }
            }
            needed.insert(&evaluator.id, requirements.to_vec());
        }
    }
    let mut grants = Grants::default();
    if !union.is_empty() {
        let prepared = pinned.prepare(&union, cancel).await.map_err(|_| {
            agent_client::failure::Failure::network("case asset preparation failed", None)
        })?;
        if !agent.is_empty() {
            grants.agent = Some(prepared.for_agent(&agent)?);
        }
        for (id, requirements) in needed {
            grants
                .evaluators
                .insert(id.clone(), prepared.for_evaluator(&requirements)?);
        }
    }
    Ok(grants)
}
