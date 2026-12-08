//! Standalone entry point for the evaluator registry maintenance operation.

use std::{
    path::PathBuf,
    time::Duration,
};

use clap::{
    Args,
    Subcommand,
};
use tokio_util::sync::CancellationToken;

use crate::{
    context::Context,
    operations::evaluators::{
        CleanupLimits,
        CleanupOutcome,
        RegistryCleanup,
        UploadAttempt,
    },
};

#[derive(Debug, Args)]
pub(crate) struct Options {
    /// Operator-owned evaluator registry storage configuration file
    #[arg(long = "storage-config", required = true)]
    registry_storage_config: Option<PathBuf>,
    #[arg(long, default_value_t = CleanupLimits::DEFAULT_MARKERS, value_parser = clap::value_parser!(u16).range(1..=256))]
    max_markers: u16,
    #[arg(long, default_value_t = CleanupLimits::DEFAULT_DELETES, value_parser = clap::value_parser!(u16).range(2..=1000))]
    max_deletes: u16,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Process one bounded page of expired upload attempts
    Once {
        #[command(flatten)]
        options: Options,
        /// Continue after the marker reported by the preceding pass
        #[arg(long)]
        after: Option<UploadAttempt>,
    },
    /// Retire one bounded page of extracted files from permanently removed releases
    Removed {
        #[command(flatten)]
        options: Options,
    },
    /// Run cleanup periodically as a standalone process
    Start {
        #[command(flatten)]
        options: Options,
        #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=86400))]
        interval_seconds: u64,
    },
}

impl Command {
    pub(super) async fn exec(self, context: Context) -> anyhow::Result<()> {
        let options = match &self {
            Self::Once { options, .. }
            | Self::Removed { options }
            | Self::Start { options, .. } => options,
        };
        let limits = CleanupLimits::new(options.max_markers, options.max_deletes)?;
        let owner = context.registry_storage_owner(options.registry_storage_config.as_deref())?;
        let cleanup = RegistryCleanup::operator(&context, owner).await?;
        let cancel = CancellationToken::new();
        match self {
            Self::Once { after, .. } => {
                let outcome = cleanup.sweep(limits, after, &cancel).await?;
                report(&outcome);
                anyhow::ensure!(
                    outcome.failed_attempts == 0,
                    "some evaluator upload attempts need retry"
                );
            }
            Self::Removed { .. } => {
                let outcome = cleanup.sweep_removed(limits, &cancel).await?;
                tracing::info!(
                    examined = outcome.examined,
                    live_preparations = outcome.live_preparations,
                    retired_releases = outcome.retired_releases,
                    deleted_keys = outcome.deleted_keys,
                    failed_releases = outcome.failed_releases,
                    "evaluator release retention sweep complete"
                );
                anyhow::ensure!(
                    outcome.failed_releases == 0,
                    "some evaluator release deletions need retry"
                );
            }
            Self::Start {
                interval_seconds, ..
            } => {
                let mut interval = tokio::time::interval(Duration::from_secs(interval_seconds));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut after = None;
                let shutdown = crate::runtime::shutdown_signal();
                tokio::pin!(shutdown);
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut shutdown => return Ok(()),
                        _ = interval.tick() => {}
                    }
                    tokio::select! {
                        biased;
                        _ = &mut shutdown => return Ok(()),
                        result = cleanup.sweep(limits, after, &cancel) => match result {
                            Ok(outcome) => {
                                report(&outcome);
                                after = outcome.next;
                            }
                            Err(error) => tracing::warn!(%error, "evaluator cleanup sweep will retry"),
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn report(outcome: &CleanupOutcome) {
    tracing::info!(
        expired_markers = outcome.expired_markers,
        published_markers_cleared = outcome.published_markers_cleared,
        reclaimed_attempts = outcome.reclaimed_attempts,
        deleted_keys = outcome.deleted_keys,
        failed_attempts = outcome.failed_attempts,
        next = outcome.next.map(|attempt| attempt.to_string()),
        "evaluator cleanup sweep complete"
    );
}
