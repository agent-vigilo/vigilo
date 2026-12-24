//! Production case asset publication benchmarks. Keep source generation,
//! evidence verification and exact fixture cleanup outside CLI measurement.
//! Transfer size and source cardinality are separate opt-in campaigns.
pub(super) mod creation;
mod distribution;
pub(super) use distribution::selection::oci::execute as evaluator_oci;
mod fixture;
mod measure;
mod oracle;

use std::{
    fs,
    path::PathBuf,
};

use anyhow::{
    Result,
    ensure,
};
use fixture::Fixture;
use measure::Lab;
use oracle::History;
use serde_json::json;

use super::{
    artifact,
    storage,
};

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Profile {
    /// Compare companion volumes through a complete CLI import.
    Distribution,
    /// Compare collection selection, recovery and reuse across releases.
    Selection,
    /// Ten thousand cases, repeated edits, recovery and shared paths.
    Matrix,
    /// Thirty thousand independent 2 MiB files and a one percent edit.
    Transfer,
    /// Exercise the default and maximum number of real file paths.
    Paths,
    /// Select one asset from a three-level catalog with 300,000 members.
    Lookup,
}

#[derive(Debug, clap::Args)]
pub(super) struct Args {
    /// Release-mode Vigilo executable from the current workspace.
    #[arg(long)]
    bin: PathBuf,
    /// Choose the publication workload. The transfer profile writes 58.6 GiB of source files.
    #[arg(long, value_enum)]
    profile: Profile,
}

pub(super) fn execute(args: Args) -> Result<u8> {
    ensure!(
        cfg!(target_os = "linux") && !cfg!(debug_assertions),
        "use an optimized Linux harness"
    );
    let binary = fs::canonicalize(args.bin)?;
    let digest = artifact::digest_file(&binary)?;
    let name = match args.profile {
        Profile::Selection => return distribution::selection::execute(binary, digest),
        Profile::Distribution => return distribution::execute(binary, digest),
        Profile::Matrix => {
            // This profile accepts a bare binary and reaches resume only after several large uploads.
            super::build::verify_help(
                &binary,
                &[
                    "dataset",
                    "00000000-0000-4000-8000-000000000001",
                    "resume",
                    "--help",
                ],
                &[
                    "dataset <UPLOAD_ID> resume",
                    "--input-file",
                    "--input-format",
                ],
            )?;
            "asset-scale-matrix"
        }
        Profile::Transfer => "asset-scale-transfer",
        Profile::Paths => "asset-scale-paths",
        Profile::Lookup => "asset-scale-lookup",
    };
    storage::asset_campaign(
        name,
        &[
            include_bytes!("asset_scale.rs"),
            include_bytes!("asset_scale/measure.rs"),
            include_bytes!("asset_scale/fixture.rs"),
            include_bytes!("asset_scale/oracle.rs"),
            include_bytes!("process.rs"),
            include_bytes!("../../../infra/performance/asset-scale.yml"),
        ],
        |services| {
            let parent = artifact::workspace_root()?.join("target/perf/runs");
            let scratch = tempfile::tempdir_in(parent)?;
            let mut lab = Lab::new(services, binary.clone(), scratch.path())?;
            let mut samples = Vec::new();
            let mut run = |mut f: Fixture,
                           scenario: &str,
                           edits: &[usize],
                           config: &str|
             -> Result<()> {
                let dir = tempfile::tempdir_in(scratch.path())?;
                let root = dir.path();
                let settings = root.join("System.toml");
                fs::write(
                    &settings,
                    format!("[stack]\ntls_minimum='classical12'\n{config}"),
                )?;
                f.write(root, scenario == "duplicates" || scenario == "paths")?;
                let mut history = History::default();
                let sample = lab.sample(root, &f, &mut history, scenario)?;
                if scenario != "warmup" {
                    samples.push(sample);
                }
                if scenario == "populate" {
                    // Keep the dataset identity and first source file. No other
                    // members of the retained tree appear in this publication.
                    f.paths = 1;
                    f.write(root, false)?;
                    samples.push(lab.sample(root, &f, &mut history, "lookup")?);
                }
                if scenario == "fresh" {
                    samples.push(lab.sample(root, &f, &mut history, "unchanged")?);
                }
                for percent in edits {
                    f.edit(root, *percent)?;
                    samples.push(lab.sample(root, &f, &mut history, &format!("edit-{percent}"))?);
                }
                if scenario == "fresh" && f.bytes == 1024 {
                    f.write(root, false)?;
                    samples.push(lab.sample(root, &f, &mut history, "restore")?);
                    f.rename(root)?;
                    samples.push(lab.sample(root, &f, &mut history, "rename")?);
                }
                if scenario == "limits" {
                    for (bad, reason) in [
                        ("max_dataset_bytes=3071", "asset exceeds byte limit"),
                        ("max_case_bytes=3071", "assets exceed max_case_bytes"),
                        ("max_paths=2", "assets exceed max_paths"),
                        ("max_per_case=2", "case asset count exceeds limits"),
                        ("max_case_bytes=512", "runtime.assets.max_case_bytes"),
                        ("max_paths=1048577", "runtime.assets.max_paths"),
                        (
                            "max_dataset_bytes=1099511627777",
                            "runtime.assets.max_dataset_bytes",
                        ),
                    ] {
                        fs::write(
                            &settings,
                            format!(
                                "[stack]\ntls_minimum='classical12'\n[runtime.assets]\nmax_file_bytes=1024\n{bad}\n"
                            ),
                        )?;
                        lab.reject(root, reason)?;
                    }
                }
                if scenario == "paths" {
                    use std::io::Write;
                    let mut file = fs::OpenOptions::new()
                        .append(true)
                        .open(root.join("cases.jsonl"))?;
                    fs::write(root.join("extra"), [1])?;
                    writeln!(
                        file,
                        "{}",
                        json!({"task_type":"generation","input":{},"assets":{"input":{"extra":{"path":"extra","media_type":"application/octet-stream"}}}})
                    )?;
                    drop(file);
                    lab.reject(root, "assets exceed max_paths")?;
                }
                dir.close()?;
                Ok(())
            };
            run(Fixture::new(6, 32, 3, false), "warmup", &[], "")?;
            match args.profile {
                Profile::Distribution | Profile::Selection => unreachable!(),
                Profile::Matrix => {
                    run(
                        Fixture::new(3, 1024, 3, false),
                        "limits",
                        &[],
                        "[runtime.assets]\nmax_file_bytes=1024\nmax_case_bytes=3072\nmax_dataset_bytes=3072\nmax_paths=3\nmax_per_case=3",
                    )?;
                    for _ in 0..4 {
                        run(
                            Fixture::new(30_000, 1024, 3, false),
                            "fresh",
                            &[1, 5, 10],
                            "",
                        )?;
                        run(Fixture::new(30_000, 1024, 3, true), "shared", &[], "")?;
                        run(Fixture::new(30_000, 1024, 3, false), "duplicates", &[], "")?;
                        run(Fixture::new(30_000, 1024, 3, false), "resume", &[], "")?;
                    }
                }
                Profile::Transfer => {
                    run(Fixture::new(30_000, 2 << 20, 3, false), "fresh", &[1], "")?
                }
                Profile::Lookup => {
                    run(Fixture::new(2, 8 << 20, 2, false), "default-case", &[], "")?;
                    run(
                        Fixture::new(4, 16 << 20, 4, false),
                        "maximum-case",
                        &[],
                        "[runtime.assets]\nmax_file_bytes=16777216\nmax_case_bytes=67108864",
                    )?;
                    run(
                        Fixture::new(48, 32, 48, false),
                        "maximum-count",
                        &[],
                        "[runtime.assets]\nmax_per_role=16\nmax_per_case=48",
                    )?;
                    run(
                        Fixture::new(300_000, 32, 12, false),
                        "populate",
                        &[],
                        "[runtime.assets]\nmax_paths=300000",
                    )?;
                }
                Profile::Paths => {
                    run(Fixture::new(65536, 1, 12, false), "paths", &[], "")?;
                    run(
                        Fixture::new(1 << 20, 1, 12, false),
                        "paths",
                        &[],
                        "[runtime.assets]\nmax_paths=1048576",
                    )?;
                }
            }
            scratch.close()?;
            ensure!(
                digest == artifact::digest_file(&binary)?,
                "binary changed during campaign"
            );
            Ok(
                json!({"schema":"asset-scale/v1","campaign":name,"binary_blake3":digest,"samples":samples}),
            )
        },
    )
}
