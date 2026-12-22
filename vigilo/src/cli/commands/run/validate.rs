//! Read-only run validation. Fold routing into the bounded ingestion pass,
//! then resolve distinct evaluator references once. Never publish the dataset,
//! open storage, contact the agent or echo user-provided contracts.

use anyhow::Context as _;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    dataset_ingestion::input::{
        self,
        InputFormat,
    },
    db::workflows::run_profile_validation::{
        self,
        Coverage,
    },
};

pub(super) async fn exec(
    context: Context,
    profile: Option<String>,
    profile_file: Option<PathBuf>,
    dataset: Option<String>,
    dataset_file: Option<PathBuf>,
) -> anyhow::Result<()> {
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let signal = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            token.cancel();
        }
    });
    let result = validate(
        &context,
        profile,
        profile_file,
        dataset,
        dataset_file,
        &cancel,
    )
    .await;
    signal.abort();
    let result = result.map_err(diagnostic)?;
    context.out().await?.write_value(&result)?;
    Ok(())
}

fn diagnostic(err: anyhow::Error) -> anyhow::Error {
    let message = format!("{err:#}");
    const MAX: usize = 4096;
    if message.len() > MAX {
        anyhow::anyhow!("{}...", &message[..message.floor_char_boundary(MAX - 3)])
    } else {
        anyhow::anyhow!(message)
    }
}

async fn validate(
    context: &Context,
    profile: Option<String>,
    profile_file: Option<PathBuf>,
    dataset: Option<String>,
    dataset_file: Option<PathBuf>,
    cancel: &CancellationToken,
) -> anyhow::Result<Value> {
    let profile_source = if profile.is_some() { "inline" } else { "file" };
    let dataset_source = if dataset.is_some() { "inline" } else { "file" };
    let profile: RunProfile = serde_json::from_value(
        create_blob::profile_input(profile, profile_file).context("profile input")?,
    )
    .context("invalid profile schema")?;
    crate::agent_client::validate_profile(&profile, false)?;
    context.agent_http_limits().check_response(&profile)?;
    let input = DatasetInput::new(dataset, dataset_file)?;
    let source = if matches!(input.format, InputFormat::Jsonl) {
        "jsonl"
    } else {
        dataset_source
    };
    let (coverage, inspection) = input::inspect_with_limits(
        input.path,
        input.format,
        context.dataset_limits(),
        Some(
            crate::operations::evaluators::EvaluatorClient::operator(context.clone(), "vigilo")
                .await?,
        ),
        cancel,
        Coverage::new(profile)?,
        Coverage::observe,
    )
    .await?;
    coverage.check_gates()?;
    let evaluators = tokio::select! {
        biased;
        _ = cancel.cancelled() => anyhow::bail!("run validation cancelled"),
        result = async {
            let db = context.dbr().await?.control().await?;
            run_profile_validation::resolve_evaluators(db, &coverage.profile).await
        } => result?,
    };
    Ok(json!({
        "data": {"valid":true,"dataset_id":inspection.supplied_id},
        "meta": {
            "profile_case_groups": coverage.profile.case_groups.len(),
            "dataset_cases": inspection.identity.case_count,
            "executability": {
                "expected_execution_count": inspection.identity.case_count,
                "expected_evaluator_execution_count": coverage.invocations,
                "unique_evaluator_ref_count": evaluators.len(),
                "runnable_evaluator_ref_count": evaluators.len(),
            },
            "sources": {"profile":profile_source, "dataset":source}
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::contracts::case_storage::FormatLimits;

    fn profile() -> RunProfile {
        serde_yaml::from_str(crate::contracts::run::PROFILE_FIXTURE).unwrap()
    }

    #[test]
    fn bounded_sources_and_unicode_diagnostics() {
        let limit = input::DOCUMENT_CAP as usize;
        let source = DatasetInput::new(Some(" ".repeat(limit)), None).unwrap();
        let path = source.path.clone();
        assert_eq!(path.metadata().unwrap().len(), limit as u64);
        drop(source);
        assert!(!path.exists());
        assert!(DatasetInput::new(Some(" ".repeat(limit + 1)), None).is_err());
        assert!(DatasetInput::new(None, None).is_err());
        assert!(DatasetInput::new(Some("{}".into()), Some(path)).is_err());
        let message = diagnostic(anyhow::anyhow!("{}", "🦀".repeat(5000))).to_string();
        assert!(message.len() <= 4096 && message.ends_with("..."));
    }

    #[tokio::test]
    async fn document_limit_is_checked_before_parsing() -> anyhow::Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        file.as_file().set_len(input::DOCUMENT_CAP + 1)?;
        let error = input::inspect(
            file.path().to_owned(),
            InputFormat::Yaml,
            &CancellationToken::new(),
            (),
            |_, _, _| Ok(()),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("exceeds 8 MiB"));
        Ok(())
    }

    #[tokio::test]
    async fn validation_matches_ingestion_and_reports_bad_routes_and_suffixes() -> anyhow::Result<()>
    {
        let cancel = CancellationToken::new();
        let mut file = tempfile::NamedTempFile::new()?;
        let path = file.path().to_owned();
        let mut p = profile();
        let group = p.case_groups[0].id.clone();
        let count = p.case_groups[0].evaluators.len() as u64;
        p.scorecard.gates.clear();
        writeln!(
            file,
            "{}",
            json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":Uuid::from_u128(10)}})
        )?;
        let first = json!({"id":Uuid::from_u128(1),"task_type":"classification","case_group":group,"input":{}});
        writeln!(file, "{first}")?;
        let inspect = || {
            input::inspect(
                path.clone(),
                InputFormat::Jsonl,
                &cancel,
                Coverage::new(p.clone()).unwrap(),
                Coverage::observe,
            )
        };
        let (coverage, inspection) = inspect().await?;
        let prepared = input::prepare(
            path.clone(),
            InputFormat::Jsonl,
            FormatLimits::default(),
            &cancel,
        )
        .await?;
        assert_eq!(prepared.identity, inspection.identity);
        drop(prepared);
        assert_eq!(coverage.invocations, count);
        let size = file.as_file().metadata()?.len();
        for (suffix, expected) in [
            (format!("{first}\n"), "duplicate case ID"),
            (first.to_string(), "final LF"),
            ("{bad}\n".into(), "invalid object JSON"),
            (
                format!(
                    "{}\n",
                    json!({"id":Uuid::from_u128(2),"task_type":"other","case_group":"unknown","input":{}})
                ),
                "did not match",
            ),
        ] {
            file.as_file().set_len(size)?;
            use std::io::Seek as _;
            file.seek(std::io::SeekFrom::End(0))?;
            file.write_all(suffix.as_bytes())?;
            let err = inspect().await.err().expect("invalid suffix");
            let message = format!("{err:#}");
            assert!(message.contains(expected), "{message}");
            if expected != "duplicate case ID" {
                assert!(message.contains("JSONL line 3"), "{message}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_stops_scanning_and_releases_admission() -> anyhow::Result<()> {
        let file = DatasetInput::new(
            Some(include_str!("fixtures/dataset-identity.json").to_string()),
            None,
        )?;
        let cancel = CancellationToken::new();
        let result = input::inspect(
            file.path.clone(),
            file.format,
            &cancel,
            cancel.clone(),
            |token, _, _| {
                token.cancel();
                Ok(())
            },
        )
        .await;
        assert!(result.unwrap_err().to_string().contains("cancelled"));
        let (_, inspection) = input::inspect(
            file.path,
            file.format,
            &CancellationToken::new(),
            (),
            |_, _, _| Ok(()),
        )
        .await?;
        assert_eq!(inspection.identity.case_count, 3);
        Ok(())
    }

    #[test]
    fn scorecard_needs_a_matching_case() {
        let mut profile = profile();
        profile.scorecard.gates[0].tags_all = vec!["missing".into()];
        let case=serde_json::from_value(json!({"id":Uuid::from_u128(1),"task_type":"classification","case_group":profile.case_groups[0].id,"input":{}})).unwrap();
        let mut coverage = Coverage::new(profile).unwrap();
        coverage.observe(&case, &[]).unwrap();
        assert!(
            coverage
                .check_gates()
                .unwrap_err()
                .to_string()
                .contains("does not match")
        );
    }
}
