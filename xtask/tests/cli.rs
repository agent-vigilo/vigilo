//! Process-level coverage for the xtask command boundary.

use std::process::Command;

#[test]
fn fixture_command_propagates_success_and_failure_exit_codes() {
    let success = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(["__perf-fixture", "--output-bytes", "4"])
        .output()
        .expect("run successful fixture command");
    assert!(success.status.success());
    assert_eq!(success.stdout, b"xxxx\n");

    let failure = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(["__perf-fixture", "--exit-code", "7"])
        .output()
        .expect("run failing fixture command");
    assert_eq!(failure.status.code(), Some(7));
}

#[test]
fn invalid_perf_command_uses_the_invalid_campaign_exit_code() {
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args([
            "perf",
            "report",
            "--run-dir",
            "target/perf/runs/does-not-exist",
        ])
        .output()
        .expect("run invalid report command");

    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("error:"));
}

#[test]
fn case_storage_output_uses_relative_paths_and_omits_host_metadata() -> anyhow::Result<()> {
    let workspace = tempfile::tempdir()?;
    std::fs::write(workspace.path().join("Cargo.toml"), "[workspace]\n")?;
    let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .current_dir(workspace.path())
        .args(["perf", "case-storage", "--publications", "1"])
        .output()?;
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout)?;
    let (digest, relative) = stdout.trim().split_once(' ').unwrap();
    let path = std::path::Path::new(relative);
    assert!(path.starts_with("target/perf/runs"));
    let bytes = std::fs::read(workspace.path().join(path))?;
    assert_eq!(blake3::hash(&bytes).to_hex().as_str(), digest);
    let report: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert!(report.get("platform").is_none());
    assert!(report.get("arch").is_none());
    assert!(
        report["samples"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty())
    );
    workspace.close()?;
    Ok(())
}
