//! Read-only profile locking. Resolve every selector under the caller's registry
//! scope and use the validated source tree to preserve hints, opaque config and
//! omitted defaults. A lock contains no grants or local database identifiers.

use std::collections::{
    HashMap,
    HashSet,
};

use anyhow::ensure;
use serde_json::Value;

use super::{
    Error,
    EvaluatorClient,
    EvaluatorSelector,
    bounded,
};
use crate::{
    contracts::{
        case_storage::identity::canonical_json,
        evaluator_abi::ResolvedEvaluator,
        run::RunProfile,
    },
    dataset_ingestion::input::{
        self,
        DOCUMENT_CAP,
    },
    db::workflows::run_profile_validation::{
        self,
        Coverage,
    },
};

/// All profile authoring paths use the same duplicate-aware YAML/JSON parser.
pub(crate) fn document(bytes: &[u8]) -> anyhow::Result<Value> {
    ensure!(bytes.len() as u64 <= DOCUMENT_CAP, "profile exceeds 8 MiB");
    let value = canonical_json(&input::yaml(bytes)?);
    // Serde also accepts positional sequences for structs. Locking needs named
    // paths even when a binding is already pinned. Leave opaque config alone.
    ensure!(value.is_object(), "profile must be an object");
    for group in object_list(&value, "case_groups")? {
        object_list(group, "evaluators")?;
    }
    ensure!(
        value.get("cases").is_none(),
        "select cases in the dataset, not the profile"
    );
    check_size(&value)?;
    Ok(value)
}

fn object_list<'a>(parent: &'a Value, field: &str) -> anyhow::Result<&'a [Value]> {
    match parent.get(field) {
        // The typed profile owns required fields and defaults.
        None => Ok(&[]),
        Some(Value::Array(items)) if items.iter().all(Value::is_object) => Ok(items),
        _ => anyhow::bail!("{field} must be an array of objects"),
    }
}

fn check_size(value: &Value) -> anyhow::Result<()> {
    ensure!(
        serde_json::to_vec(value)?.len() as u64 <= DOCUMENT_CAP,
        "profile exceeds encoded 8 MiB limit"
    );
    Ok(())
}

impl EvaluatorClient {
    /// Return a portable copy of a YAML or JSON profile with inline publication
    /// IDs. Existing pins must resolve under current caller visibility. No dataset
    /// is inspected, no agent is contacted and no registry state is changed.
    /// Embedded callers can lock callback profiles without installing a delivery
    /// service. The run host still checks its delivery support during preparation.
    pub async fn lock_profile(&self, source: &[u8]) -> Result<Value, Error> {
        let (mut payload, profile) = self.parse_profile(source)?;
        let resolved = self.resolve_profile(&profile).await?;
        // The resolver already authenticated pinned selectors, including aliases.
        // Only bare references need rewriting, always by exact signed reference.
        let pins: HashMap<_, _> = resolved
            .into_iter()
            .map(|r| (r.evaluator_ref, r.publication_id))
            .collect();
        for (g, group) in profile.case_groups.iter().enumerate() {
            for (b, binding) in group.evaluators.iter().enumerate() {
                let authored = &binding.evaluator_ref;
                if EvaluatorSelector::parse(authored)
                    .map_err(Error::Dependency)?
                    .publication_id()
                    .is_none()
                {
                    let pin = pins
                        .get(authored)
                        .ok_or(Error::InvalidInput("missing evaluator publication"))?;
                    let reference = payload
                        .get_mut("case_groups")
                        .and_then(|groups| groups.get_mut(g))
                        .and_then(|group| group.get_mut("evaluators"))
                        .and_then(|bindings| bindings.get_mut(b))
                        .and_then(|binding| binding.get_mut("ref"))
                        .filter(|value| value.as_str() == Some(authored))
                        .ok_or(Error::InvalidInput("invalid evaluator binding path"))?;
                    *reference = format!("{authored}@{pin}").into();
                }
            }
        }
        check_size(&payload).map_err(|_| Error::InvalidInput("locked profile exceeds 8 MiB"))?;
        Ok(payload)
    }

    pub(super) fn parse_profile(&self, source: &[u8]) -> Result<(Value, RunProfile), Error> {
        let payload = document(source)
            .map_err(|_| Error::InvalidInput("invalid or oversized run profile document"))?;
        let profile: RunProfile = serde_json::from_value(payload.clone())
            .map_err(|_| Error::InvalidInput("invalid run profile schema"))?;
        crate::agent_client::validate_profile(
            &profile,
            self.runtime
                .cli
                .as_ref()
                .is_none_or(|cli| cli.callback_issuer().is_some()),
        )
        .map_err(|_| Error::InvalidInput("invalid agent or harness configuration"))?;
        if let Some(cli) = &self.runtime.cli {
            cli.agent_http_limits()
                .check_response(&profile)
                .map_err(|error| Error::AgentHttpLimit(error.to_string()))?;
        }
        let profile = Coverage::new(profile)
            .map_err(|_| Error::InvalidInput("invalid scorecard limits"))?
            .profile;
        let mut groups = HashSet::new();
        if !profile
            .case_groups
            .iter()
            .all(|group| groups.insert(&group.id))
        {
            return Err(Error::InvalidInput("duplicate case group"));
        }
        Ok((payload, profile))
    }

    pub(super) async fn resolve_profile(
        &self,
        profile: &RunProfile,
    ) -> Result<Vec<ResolvedEvaluator>, Error> {
        self.validate_release_permissions().await?;
        let resolved = bounded(async {
            let mut connection = self.connection().await?;
            let rows =
                run_profile_validation::resolve_evaluators_with(&mut connection, profile).await?;
            connection.finish().await?;
            Ok(rows)
        })
        .await?;
        if resolved.is_empty() {
            return Err(Error::InvalidInput("profile requires evaluator bindings"));
        }
        Ok(resolved)
    }
}
