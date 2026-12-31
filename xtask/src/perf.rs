//! External performance-harness command surface.
//!
//! The harness builds immutable release snapshots, resolves versioned workload
//! profiles, executes single-binary or counterbalanced comparison campaigns,
//! and writes machine-readable artifacts. It treats unsupported or incomplete
//! campaigns as invalid results instead of silently reducing their scope.
//!
//! # Module overview
//!
//! - `config` and `model` define the versioned input and output contracts.
//! - `build` creates immutable Vigilo snapshots and records their provenance.
//! - `schedule` and `stats` define sampling order and comparison semantics.
//! - `scaling` fits registered continuous or stepped component models, while
//!   `diagnostics` renders post-timing PostgreSQL planning, buffer, and WAL
//!   observations without changing gates.
//! - `calibration` turns canonical no-change and bounded-capacity evidence into
//!   reviewed budget/profile candidates and immutable baseline artifacts.
//! - `projection` combines bounded-capacity evidence with a named deployment
//!   input to expose resource demand, limit provenance, and confidence.
//! - `reliability` owns soak/recovery evidence and fail-closed verdicts for
//!   progress, resources, amplification, and reconnect deadlines.
//! - `process` owns bounded child execution and platform resource collection.
//! - `service`, `fixture`, and `workload` provision isolated dependencies,
//!   render deterministic inputs, execute service-backed workloads, and apply
//!   exact correctness oracles.
//! - `command` orchestrates run and comparison campaigns; `artifact` persists
//!   checkpoints, `provenance` freezes their validated input contracts, and
//!   `report` derives human-readable views from JSON results.
//! - `check` validates these contracts and isolation boundaries without
//!   provisioning benchmark services.
//!
//! `build` and campaign commands share a workspace lease. A measured sample is
//! accepted only after its process result and workload oracle are valid; timing
//! alone never makes a sample successful.

mod artifact;
mod asset_catalog;
mod asset_packs;
mod asset_scale;
mod asset_storage;
mod build;
mod calibration;
mod case_storage;
mod check;
mod command;
mod config;
mod diagnostics;
mod fixture;
mod model;
#[path = "../../vigilo/tests/support/postgres_probe.rs"]
mod postgres_probe;
pub(crate) mod process;
mod projection;
mod provenance;
mod query_budget;
mod reliability;
mod report;
mod response_storage;
mod scaling;
mod schedule;
mod service;
mod stats;
mod storage;
mod workload;

use std::{
    path::PathBuf,
    thread,
    time::Duration,
};

use anyhow::Result;
use clap::{
    Args,
    Subcommand,
};

/// Exit status for a completed campaign with no failing gate.
pub const EXIT_PASS: u8 = 0;
/// Exit status for a correctness failure or confirmed performance regression.
pub const EXIT_REGRESSION: u8 = 1;
/// Exit status for an unsupported, invalid, inconclusive, or incomplete result.
pub const EXIT_INVALID: u8 = 2;

/// Arguments for the `cargo perf` command family.
#[derive(Debug, Args)]
pub struct PerfArgs {
    #[command(subcommand)]
    command: PerfCommand,
}

#[derive(Debug, Subcommand)]
enum PerfCommand {
    /// Compare batched PostgreSQL and paged Ceph catalogs on disposable services.
    AssetCatalog,
    /// Measure publication, catalog routing and pinned asset replay on PostgreSQL and Ceph.
    AssetPublication,
    /// Measure governance retention extensions on 30,000 versioned Ceph objects.
    AssetRetention,
    /// Verify the production dataset CLI on disposable PostgreSQL and Ceph.
    AssetScale(asset_scale::Args),
    /// Exercise an isolated loopback OCI registry with synthetic evaluator releases.
    EvaluatorOci {
        /// Compare 8, 64 and 256 MiB plain tar targets with separate gzip JSONL.
        #[arg(long)]
        tar_volumes: bool,
        /// Compare signed directory, history and volume descriptor layouts.
        #[arg(long, conflicts_with = "tar_volumes")]
        layouts: bool,
        /// Measure frozen signed release proofs and directory insertions.
        #[arg(long, conflicts_with_all = ["tar_volumes", "layouts"])]
        records: bool,
    },
    /// Race asset publishers and verify recovery and exact staging cleanup.
    AssetContention,
    /// Compare chunk-scoped asset retrieval on pinned Ceph publications.
    AssetWorkers,
    /// Read one pinned publication in a watchdog-bounded worker process.
    #[command(hide = true)]
    AssetWorkerTrial(asset_catalog::publication::workers::Trial),
    /// Compare immutable individual assets and small packs on disposable Ceph.
    AssetPacks,
    /// Measure local asset hashing, revalidation and staging without services.
    AssetStorage,
    /// Run one watchdog-bounded client process for the asset campaign.
    #[command(hide = true)]
    AssetStorageTrial(asset_storage::Trial),
    /// Compare response retention layouts on isolated PostgreSQL and Ceph.
    ResponseStorage,
    /// Compare exact byte ranges and whole packs on the same scoped response data.
    ResponseRanges,
    /// Measure case segment rewrites and local reads across publications.
    CaseStorage(case_storage::Args),
    /// Measure source scans, publication resources and PostgreSQL index construction.
    CasePublication(case_storage::BrowsingArgs),
    /// Run one isolated client sample for the case publication campaign.
    #[command(hide = true)]
    CasePublicationTrial(case_storage::publication::Trial),
    /// Measure unique storage and reclamation across pinned publications.
    CaseRetention(case_storage::BrowsingArgs),
    /// Compare bytes and requests as publication, browsing and run frequencies change.
    CaseCrossover(case_storage::crossover::Inputs),
    /// Compare cursor traversal and case reads using an isolated local PostgreSQL index.
    CaseBrowsing(case_storage::BrowsingArgs),
    /// Measure verified segment uploads and serial scans on local Ceph.
    CaseCeph(case_storage::BrowsingArgs),
    /// Compare concurrent chunk processing with isolated PostgreSQL and Ceph.
    CaseWorkers(case_storage::BrowsingArgs),
    /// Verify that the harness is safe and ready before local or CI use.
    Check(check::CheckArgs),
    /// Create a reusable, verified test subject from one Vigilo revision.
    Build(build::BuildArgs),
    /// Exercise one test subject; this does not compare revisions.
    Run(command::RunArgs),
    /// Regression-test a candidate against a baseline on the same host.
    Compare(command::CompareArgs),
    /// Recreate readable output from an existing report without rerunning workloads.
    Report(report::ReportArgs),
    /// Turn canonical stability and capacity runs into reviewed gating inputs.
    Calibrate(calibration::CalibrateArgs),
    /// Derive component cost and scaling models from a completed reference run.
    Model(scaling::ModelArgs),
    /// Estimate a named deployment's resource needs from measured capacity.
    Project(projection::ProjectArgs),
    /// Investigate captured PostgreSQL behavior without changing the run verdict.
    Diagnose(diagnostics::DiagnoseArgs),
    /// Check absolute statement budgets against complete, correctness-verified samples.
    CheckQueries(query_budget::QueryBudgetArgs),
}

/// Arguments for the hidden subprocess fixture used by lifecycle tests.
#[derive(Debug, Args)]
pub struct FixtureArgs {
    #[arg(long, default_value_t = 0)]
    delay_ms: u64,
    #[arg(long, default_value_t = 0)]
    output_bytes: usize,
    #[arg(long, default_value_t = 0)]
    exit_code: i32,
}

/// Dispatches a parsed performance-harness command and returns its process code.
pub fn run(args: PerfArgs) -> Result<u8> {
    match args.command {
        PerfCommand::AssetCatalog => asset_catalog::execute(),
        PerfCommand::AssetWorkers => asset_catalog::publication::workers::execute(),
        PerfCommand::AssetWorkerTrial(args) => asset_catalog::publication::workers::trial(args),
        PerfCommand::AssetContention => asset_catalog::publication::contention::execute(),
        PerfCommand::EvaluatorOci {
            tar_volumes,
            layouts,
            records,
        } => asset_scale::evaluator_oci(tar_volumes, layouts, records),
        PerfCommand::AssetScale(args) => asset_scale::execute(args),
        PerfCommand::AssetPublication => asset_catalog::publication::execute(),
        PerfCommand::AssetRetention => storage::retention::execute(),
        PerfCommand::AssetPacks => asset_packs::execute(),
        PerfCommand::AssetStorage => asset_storage::execute(),
        PerfCommand::AssetStorageTrial(args) => asset_storage::trial(args),
        PerfCommand::CasePublication(args) => case_storage::publication::execute(args),
        PerfCommand::CasePublicationTrial(args) => case_storage::publication::trial(args),
        PerfCommand::ResponseStorage => response_storage::execute(),
        PerfCommand::ResponseRanges => response_storage::ranges::execute(),
        PerfCommand::CaseStorage(args) => case_storage::execute(args),
        PerfCommand::CaseRetention(args) => case_storage::case_retention(args),
        PerfCommand::CaseCrossover(args) => case_storage::crossover::execute(args),
        PerfCommand::CaseBrowsing(args) => case_storage::browse(args),
        PerfCommand::CaseCeph(args) => case_storage::ceph::execute(args),
        PerfCommand::CaseWorkers(args) => case_storage::ceph::workers::execute(args),
        PerfCommand::Check(args) => check::execute(args),
        PerfCommand::Build(args) => build::execute(args),
        PerfCommand::Run(args) => command::run_single(args),
        PerfCommand::Compare(args) => command::compare(args),
        PerfCommand::Report(args) => report::execute(args),
        PerfCommand::Calibrate(args) => calibration::execute(args),
        PerfCommand::Model(args) => scaling::execute(args),
        PerfCommand::Project(args) => projection::execute(args),
        PerfCommand::Diagnose(args) => diagnostics::execute(args),
        PerfCommand::CheckQueries(args) => query_budget::execute(args),
    }
}

/// Runs the hidden deterministic subprocess fixture used by harness self-tests.
pub fn run_fixture(args: FixtureArgs) -> Result<u8> {
    thread::sleep(Duration::from_millis(args.delay_ms));
    if args.output_bytes > 0 {
        println!("{}", "x".repeat(args.output_bytes));
    }
    Ok(args.exit_code.clamp(0, u8::MAX as i32) as u8)
}

/// Runs the opt-in live service integration fixture.
pub fn run_service_fixture() -> Result<u8> {
    let root = artifact::workspace_root()?;
    service::integration_self_test(&root)?;
    Ok(EXIT_PASS)
}

/// Returns the repository-relative directory containing campaign profiles.
fn default_profile_dir() -> PathBuf {
    PathBuf::from("performance/profiles")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_exit_codes_are_clamped_to_process_range() {
        assert_eq!(
            run_fixture(FixtureArgs {
                delay_ms: 0,
                output_bytes: 0,
                exit_code: -1,
            })
            .unwrap(),
            0
        );
        assert_eq!(
            run_fixture(FixtureArgs {
                delay_ms: 0,
                output_bytes: 0,
                exit_code: 300,
            })
            .unwrap(),
            u8::MAX
        );
        assert_eq!(default_profile_dir(), PathBuf::from("performance/profiles"));
    }
}
