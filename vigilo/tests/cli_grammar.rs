//! Service-free process contract for the public Vigilo command grammar.
//!
//! Each child runs in a disposable directory without deployment credentials.
//! A database-backed command can prove that it passed parsing by reaching the
//! missing database diagnostic. These checks make no claim about live dispatch.

use std::{
    fs,
    process::Output,
    time::Duration,
};

use tempfile::TempDir;
use tokio::{
    process::Command,
    time::timeout,
};

const ID: &str = "00000000-0000-4000-8000-000000000001";
const EVALUATOR: &str = "vigilo/image-exact:0.1.0";
const KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct Fixture(TempDir);

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        for (name, contents) in [
            (
                "System.toml",
                "[services.storage.runs]\nbinding_file = 'storage.toml'\n",
            ),
            (
                "storage.toml",
                "adapter='s3'\nalias='fixture-storage'\nbucket='fixture-bucket'\nprefix='runs'\nregion='us-east-1'\n",
            ),
            ("input.json", "{}"),
            ("public.pem", "unread"),
            ("existing.jsonl", "preserve"),
        ] {
            fs::write(root.path().join(name), contents).unwrap();
        }
        Self(root)
    }

    // Each whitespace-delimited token represents one argv entry. Expand only
    // complete placeholders so command words inside option values stay intact.
    async fn run(&self, line: &str) -> Output {
        self.run_with_env(line, &[]).await
    }

    async fn run_with_env(&self, line: &str, env: &[(&str, &str)]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_vigilo"));
        command
            .current_dir(self.0.path())
            .env_clear()
            .envs(env.iter().copied())
            .env("NO_COLOR", "1")
            .env("TOKIO_WORKER_THREADS", "1")
            .kill_on_drop(true)
            .args(line.split_ascii_whitespace().map(|word| match word {
                "ID" => ID,
                "NIL" => "00000000-0000-0000-0000-000000000000",
                "BLANK" => "  ",
                "E" => EVALUATOR,
                "KEY" => KEY,
                other => other,
            }));
        // Preserve instrumentation when this target runs under coverage.
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        let output = timeout(Duration::from_secs(15), command.output())
            .await
            .unwrap_or_else(|_| panic!("timed out: {line}"))
            .unwrap();
        assert_eq!(
            fs::read(self.0.path().join("existing.jsonl")).unwrap(),
            b"preserve",
            "{line}"
        );
        assert!(!self.0.path().join("new.jsonl").exists(), "{line}");
        output
    }
}

#[derive(Clone, Copy)]
enum Expected {
    Database,
    UsageError,
}

// Report every discrepancy in a family so a red run inventories the entire
// cutover, even when the first path in that family is still unsupported.
async fn check(expected: Expected, cases: &[&str]) {
    let fixture = Fixture::new();
    let mut failures = Vec::new();
    for line in cases {
        let output = fixture.run(line).await;
        let error = String::from_utf8_lossy(&output.stderr);
        let code = output.status.code();
        let ok = match expected {
            Expected::Database => code == Some(1) && error.contains("DATABASE_URL"),
            Expected::UsageError => {
                code == Some(2)
                    && !error.trim().is_empty()
                    && !error.contains("DATABASE_URL")
                    && !error.contains("invalid database configuration")
            }
        };
        if !ok || !output.stdout.is_empty() {
            failures.push(format!(
                "{line} -> {code:?}, stdout {} bytes, stderr {}",
                output.stdout.len(),
                error.trim()
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} mismatches\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn collection_operations_and_process_modes() {
    check(
        Expected::Database,
        &[
            "setup",
            "run create --profile {} --dataset-upload-id ID --config System.toml",
            "evaluator cleanup once --storage-config storage.toml",
            "evaluator cleanup start --storage-config storage.toml",
            "evaluator evict --storage-config storage.toml",
            "run create --profile {} --dataset {} --storage-config storage.toml --run-id ID --prepare-only",
            "run validate --profile {} --dataset {}",
            "dataset upload --input-file input.json --input-format json --storage-config storage.toml --upload-id ID",
            "dataset expire",
            "database list",
            "rebalance plan --to drain --dry-run",
            "rebalance plan --target other",
            "evaluator list",
            "evaluator search show",
            "evaluator E show",
            "evaluator E collection list",
            "evaluator E collection demo show",
            "evaluator E collection demo case list",
            "evaluator E collection --name=list show",
            "coordinator --messaging-url amqp://localhost once",
            "coordinator --messaging-url amqp://localhost start",
            "worker --messaging-url amqp://localhost once",
            "worker --messaging-url amqp://localhost start",
        ],
    )
    .await;
}

#[tokio::test]
async fn run_and_shard_selectors() {
    check(
        Expected::Database,
        &[
            "run ID watch",
            "run ID status -q -f toon",
            "-q -f toon run ID cancel",
            "run ID results",
            "run ID export --format jsonl",
            "run ID shard list",
            "run ID shard 0 show",
            "run ID shard 127 placement show",
            "run ID shard 1 assign --to move",
            "run ID shard 1 move --to other --dry-run",
            "run ID shard 1 move --alias other --verify-only --force",
            "run ID shard 1 abort-move --from main --to other",
            "run ID shard 1 abort-move --source main --target other",
        ],
    )
    .await;
}

#[tokio::test]
async fn dataset_upload_selectors() {
    check(
        Expected::Database,
        &[
            "dataset ID status",
            "dataset ID abort",
            "dataset ID cleanup --storage-config storage.toml",
            "dataset ID resume --input-file input.json --input-format json --storage-config storage.toml",
            "dataset ID source list --storage-config storage.toml --page-size 1 --cursor status",
            "dataset ID download --storage-config storage.toml --source list --output-file new.jsonl",
        ],
    )
    .await;
}

#[tokio::test]
async fn configured_storage_supplies_dataset_defaults() {
    check(
        Expected::Database,
        &[
            "--config System.toml dataset ID cleanup",
            "--config System.toml dataset ID source list",
            "dataset ID download --output-file new.jsonl --config=System.toml",
        ],
    )
    .await;
}

#[tokio::test]
async fn evaluator_and_publisher_selectors() {
    check(
        Expected::Database,
        &[
            "evaluator E test --input {}",
            "evaluator E test --request {}",
            "evaluator E test --request-file input.json",
            "evaluator E test --input-file input.json",
            "evaluator E set-state removed --state-reason restore",
            "evaluator E restore --reason show",
            "evaluator E visibility-history --limit 1",
            "evaluator publisher-key --namespace vigilo register public.pem",
            "evaluator publisher-key --namespace vigilo list --after KEY",
            "evaluator signing-key KEY contain-compromise --reason issue",
            "evaluator publisher-key KEY --namespace vigilo revoke",
            "evaluator publisher-key KEY --namespace vigilo contain-compromise --reason issue --all-versions",
            "evaluator publisher-key KEY --namespace vigilo contain-compromise --reason issue --version E",
        ],
    )
    .await;
}

#[tokio::test]
async fn database_and_rebalance_selectors() {
    check(
        Expected::Database,
        &[
            "database east register --database-url-env TEST_URL --defer-env-validation",
            "database east activate",
            "database east drain",
            "database east disable",
            "database --alias=drain disable",
            "database --alias=disable drain",
            "database --alias=help activate",
            "database --alias=list activate",
            "database --alias=add activate",
            "database --alias=--quiet drain",
            "rebalance ID apply --lease-seconds 1",
            "rebalance ID verify",
            "rebalance ID cancel",
        ],
    )
    .await;
}

#[tokio::test]
async fn reject_old_item_orders() {
    check(
        Expected::UsageError,
        &[
            "run watch ID",
            "run status ID",
            "run cancel ID",
            "run results ID",
            "run export ID",
            "run shard list ID",
            "run shard show ID 0",
            "run shard assign ID 0 --to east",
            "run shard move ID 0 --to east",
            "run shard abort-move ID 0 --from west --to east",
            "dataset resume ID --input-file input.json --input-format json --storage-config storage.toml",
            "dataset sources ID --storage-config storage.toml",
            "--config System.toml dataset sources ID",
            "dataset download ID --output-file new.jsonl --config=System.toml",
            "dataset download ID --storage-config storage.toml --output-file existing.jsonl",
            "dataset status ID",
            "dataset abort ID",
            "dataset cleanup ID --storage-config storage.toml",
            "database register east --database-url-env TEST_URL",
            "database activate east",
            "database drain east",
            "database disable east",
            "rebalance apply ID",
            "rebalance verify ID",
            "rebalance cancel ID",
            "evaluator show E",
            "evaluator test E --input {}",
            "evaluator restore E --reason reason",
            "evaluator visibility-history E",
            "evaluator set-state E active",
            "evaluator publisher-keys --namespace vigilo list",
        ],
    )
    .await;
}

#[tokio::test]
async fn reject_retired_commands() {
    check(
        Expected::UsageError,
        &[
            "evaluators",
            "evaluators list",
            "shard databases list",
            "shard placements list ID",
            "shard placements show ID 0",
            "shard placements set ID 0 --alias east",
            "shard route ID 0",
            "shard move ID 0 --alias east",
            "shard move-abort ID 0 --source west --to east",
            "shard rebalance verify ID",
            "database add east --database-url-env TEST_URL",
            "run test --profile {} --dataset {}",
        ],
    )
    .await;
}

#[tokio::test]
async fn reject_ambiguous_and_duplicate_selectors() {
    check(
        Expected::UsageError,
        &[
            "database disable drain",
            "database drain disable",
            "database activate list",
            "database list activate",
            "database add activate",
            "database register activate",
            "database activate drain",
            "database add activate --database-url-env TEST_URL",
            "database register activate --database-url-env TEST_URL",
            "database --alias=east west drain",
            "database east --alias=east drain",
            "database --alias=east --alias=west activate",
            "database --alias=east list",
            "evaluator E show E",
            "evaluator E list",
            "evaluator E search show",
            "evaluator E collection demo --name=other show",
            "evaluator E collection list show",
            "evaluator E collection demo list",
            "run ID ID cancel",
            "dataset ID status ID",
            "rebalance ID ID apply",
        ],
    )
    .await;
}

#[tokio::test]
async fn reject_missing_or_malformed_selectors_before_configuration() {
    check(
        Expected::UsageError,
        &[
            "run",
            "run ID",
            "run invalid status",
            "run status nope",
            "run ID shard show",
            "run ID shard -1 show",
            "run ID shard 128 show",
            "run ID shard x show",
            "run ID shard 0 list",
            "run ID shard 0 placement",
            "dataset bad status",
            "dataset ID source",
            "dataset ID sources",
            "database east",
            "rebalance bad apply",
            "evaluator show",
            "evaluator collection list",
            "evaluator E collection show",
            "evaluator E collection case list",
            "evaluator bad show",
            "evaluator vigilo/image-exact show",
            "evaluator signing-key invalid contain-compromise --reason issue",
            "evaluator signing-key KEY contain-compromise",
            "evaluator signing-key KEY contain-compromise --reason BLANK",
            "evaluator signing-key KEY --namespace vigilo contain-compromise --reason issue",
            "evaluator signing-key KEY contain-compromise --reason issue --all-versions",
            "evaluator publisher-key invalid --namespace vigilo revoke",
            "coordinator --messaging-url amqp://localhost",
            "worker --messaging-url amqp://localhost",
            "--config System.toml dataset bad download --output-file existing.jsonl",
            "dataset ID download --output-file new.jsonl --config System.toml extra",
        ],
    )
    .await;
}

#[tokio::test]
async fn reject_missing_operands_and_conflicting_modes() {
    check(
        Expected::UsageError,
        &[
            "dataset ID source list",
            "dataset ID download --output-file new.jsonl",
            "run ID shard 1 move --to east --dry-run --verify-only",
            "run ID shard 1 abort-move --to east",
            "database east register",
            "rebalance ID apply --lease-seconds 0",
            "dataset ID source list --storage-config storage.toml --page-size 101",
            "evaluator E test",
            "evaluator E test --input {} --input-file input.json",
            "evaluator E restore",
            "evaluator E set-state removed",
            "evaluator publisher-key KEY --namespace vigilo contain-compromise --reason issue",
            "evaluator publisher-key KEY --namespace vigilo contain-compromise --reason issue --version E --all-versions",
            "setup --skip-evaluators --evaluators 2026.01.01.1",
        ],
    )
    .await;
}

#[tokio::test]
async fn local_limits_support_default_json_and_quiet_toon() {
    let fixture = Fixture::new();
    let json = fixture.run("dataset limits").await;
    assert!(json.status.success(), "{json:?}");
    let payload: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
    let effective = payload["data"]["assets"]["max_case_bytes"]["effective"]
        .as_u64()
        .unwrap();
    for line in ["-q -f toon dataset limits", "dataset limits -q -f toon"] {
        let output = fixture.run(line).await;
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{line}: {output:?}"
        );
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.lines().any(|line| line == "data:"));
        let bytes = text.split_once("max_case_bytes:").unwrap().1;
        let expected = format!("effective: {effective}");
        assert!(
            bytes
                .lines()
                .skip(1)
                .take_while(|line| line.starts_with("      "))
                .any(|line| line.trim() == expected)
        );
    }
}

#[tokio::test]
async fn evaluator_help_keeps_file_operands() {
    let fixture = Fixture::new();
    for (line, operand) in [
        ("evaluator package --help", "<EVALUATOR_PATH>"),
        ("evaluator verify -h", "<ARCHIVE>"),
        ("evaluator publish --help", "<EVALUATOR_PATH>"),
    ] {
        let output = fixture.run(line).await;
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success()
                && text
                    .lines()
                    .any(|line| line.starts_with("Usage:") && line.contains(operand)),
            "{line}: {output:?}"
        );
    }
}

#[tokio::test]
async fn help_requires_an_operation_and_keeps_parent_selectors() {
    let fixture = Fixture::new();
    let mut failures = Vec::new();
    // Match required selectors in order without depending on option wrapping
    // or on a specific spelling for the evaluator and collection metavariables.
    for (line, pattern) in [
        ("run -h", "run <COMMAND>"),
        ("worker --help", "worker <COMMAND>"),
        ("coordinator -h", "coordinator <COMMAND>"),
        ("run ID status --help", "run <RUN_ID> status"),
        ("run ID shard list -h", "run <RUN_ID> shard list"),
        ("run ID shard 0 show --help", "run <RUN_ID> shard <> show"),
        (
            "run ID shard 0 placement show -h",
            "run <RUN_ID> shard <> placement show",
        ),
        (
            "dataset ID source list --help",
            "dataset <UPLOAD_ID> source list",
        ),
        ("database east activate -h", "database <ALIAS> activate"),
        (
            "rebalance ID apply --help",
            "rebalance <OPERATION_ID> apply",
        ),
        ("evaluator E show --help", "evaluator <> show"),
        (
            "evaluator E collection demo case list -h",
            "evaluator <> collection <> case list",
        ),
        (
            "help evaluator collection case list",
            "evaluator <> collection <> case list",
        ),
    ] {
        let output = fixture.run(line).await;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let usage = stdout
            .lines()
            .find(|s| s.starts_with("Usage:"))
            .unwrap_or_default();
        let mut words = usage.split_ascii_whitespace();
        let matched = pattern.split_ascii_whitespace().all(|token| {
            words.any(|word| {
                word == token || (token == "<>" && word.starts_with('<') && word.ends_with('>'))
            })
        });
        if !output.status.success() || !matched {
            failures.push(format!(
                "{line} -> {:?} {usage}, expected {pattern}",
                output.status.code()
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// An absent file proves the discovery parse rejects the request before loading
// configuration. A readable file and no file exercise the final parse as well.
async fn check_preflight(invalid: &[&str], valid: &[&str]) {
    let fixture = Fixture::new();
    let mut failures = Vec::new();
    for prefix in ["", "--config System.toml ", "--config absent.toml "] {
        for (cases, accepted) in [(invalid, false), (valid, true)] {
            for case in cases {
                let line = format!("{prefix}{case}");
                let output = fixture.run(&line).await;
                let error = String::from_utf8_lossy(&output.stderr);
                let code = output.status.code();
                let ok = if accepted {
                    let expected = if prefix.contains("absent") {
                        "absent.toml"
                    } else {
                        "DATABASE_URL"
                    };
                    code == Some(1) && error.contains(expected)
                } else {
                    code == Some(2)
                        && !error.trim().is_empty()
                        && !error.contains("invalid System.toml")
                        && !error.contains("DATABASE_URL")
                };
                if !ok || !output.stdout.is_empty() {
                    failures.push(format!("{line} -> {code:?}: {error}"));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} mismatches\n{}",
        failures.len(),
        3 * (invalid.len() + valid.len()),
        failures.join("\n")
    );
}

#[tokio::test]
async fn publication_requires_both_signing_arguments_before_configuration() {
    check_preflight(
        &[
            "evaluator publish .",
            "evaluator publish . --publisher-key KEY",
            "evaluator publish . --signature public.pem",
            "evaluator publish . --publisher-key malformed --signature public.pem",
            "evaluator publish . --namespace bad/name --publisher-key KEY --signature public.pem",
        ],
        &["evaluator publish . --publisher-key KEY --signature public.pem"],
    )
    .await;
}

#[tokio::test]
async fn publication_usage_includes_required_signing_arguments() {
    let fixture = Fixture::new();
    for line in [
        "evaluator publish -h",
        "evaluator publish --help",
        "help evaluator publish",
    ] {
        let output = fixture.run(line).await;
        let text = String::from_utf8_lossy(&output.stdout);
        let usage = text.lines().find(|s| s.starts_with("Usage:")).unwrap();
        assert!(
            output.status.success()
                && usage.contains("--publisher-key <")
                && usage.contains("--signature <")
                && usage.contains("<EVALUATOR_PATH>"),
            "{line}: {usage}"
        );
    }
}

#[tokio::test]
async fn publisher_scope_is_validated_before_configuration() {
    let scope =
        "evaluator publisher-key KEY --namespace vigilo contain-compromise --reason incident";
    let mut full = scope.to_owned();
    for version in 0..64 {
        full.push_str(&format!(" --version vigilo/test:1.0.{version}"));
    }
    check_preflight(
        &[
            "evaluator publisher-key --namespace= list",
            "evaluator publisher-key --namespace vigilo register public.pem --owner-id invalid",
            "evaluator publisher-key --namespace vigilo register public.pem --owner-id NIL",
            "evaluator publisher-key --namespace bad/name list",
            &format!("{scope} --version E --version E"),
            &format!("{scope} --version other/test:1.0.0"),
            &format!("{full} --version vigilo/test:1.0.64"),
        ],
        &[
            &full,
            "evaluator publisher-key --namespace vigilo register public.pem --owner-id ID",
            &format!("{scope} --all-versions"),
            &format!("{scope} --version E"),
        ],
    )
    .await;
}

#[tokio::test]
async fn routing_operands_and_budgets_are_validated_before_configuration() {
    check_preflight(
        &[
            "database east register --database-url-env=",
            "database east register --database-url-env BLANK --defer-env-validation",
            "run ID shard 0 assign --to=",
            "run ID shard 0 move --to BLANK",
            "run ID shard 0 move --alias=",
            "run ID shard 0 abort-move --from= --to east",
            "run ID shard 0 abort-move --from west --to=",
            "rebalance plan --to=",
            "rebalance plan --from BLANK --to east",
            "rebalance plan --to east --max-items 0",
            "rebalance ID apply --max-items 0",
            "rebalance ID verify --max-items 0",
        ],
        &[
            "database east register --database-url-env DB_EAST",
            "run ID shard 0 move --alias east",
            "run ID shard 0 assign --to east",
            "run ID shard 0 abort-move --source west --target east",
            "rebalance plan --from west --target east --max-items 1",
            "rebalance ID apply --max-items 1",
            "rebalance ID verify --max-items 1",
        ],
    )
    .await;
}

#[tokio::test]
async fn dataset_upload_ids_are_nonnil_before_configuration() {
    check_preflight(
        &[
            "dataset NIL status",
            "dataset NIL abort",
            "dataset NIL download --storage-config storage.toml --output-file new.jsonl",
            "dataset upload --input-file input.json --input-format json --storage-config storage.toml --upload-id NIL",
            "run create --profile {} --dataset-upload-id NIL --storage-config storage.toml",
        ],
        &[
            "dataset ID status",
            "dataset upload --input-file input.json --input-format json --storage-config storage.toml --upload-id ID",
            "run create --profile {} --dataset-upload-id ID --storage-config storage.toml",
        ],
    ).await;
}

#[tokio::test]
async fn official_selection_paging_and_offline_arguments() {
    // Unknown commands also exit 2. Require real command help before any
    // rejection can count as evidence for selector or source validation.
    let fixture = Fixture::new();
    for (path, flags) in [
        ("list", &["--limit", "--cursor"][..]),
        ("search", &["--limit", "--cursor"]),
        ("version list", &["--name", "--limit", "--cursor"]),
        ("E show", &[]),
        ("E install", &["--dry-run"]),
        ("install", &["--latest-compatible", "--all", "--dry-run"]),
    ] {
        let line = format!("evaluator official {path} --help");
        let output = fixture.run(&line).await;
        assert!(
            output.status.success(),
            "{line}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let help = String::from_utf8(output.stdout).unwrap();
        assert!(
            help.contains("vigilo evaluator official "),
            "{line}: {help}"
        );
        for flag in flags.iter().chain(&["--snapshot", "--from-dir"]) {
            assert!(help.contains(flag), "{line} missing {flag}");
        }
    }
    check(
        Expected::UsageError,
        &[
            "evaluator official install",
            "evaluator official install --all --latest-compatible image-exact",
            "evaluator official install --latest-compatible E",
            "evaluator official E install --all",
            "evaluator official E install --latest-compatible image-exact",
            "evaluator official vigilo/image-exact:latest install",
            "evaluator official list --limit 0",
            "evaluator official search image --limit 201",
            "evaluator official version list",
            "evaluator official list --from-dir .",
            "evaluator official install --all --dry-run --from-dir .",
        ],
    )
    .await;
}

#[tokio::test]
async fn setup_help_separates_database_bootstrap_from_official_installation() {
    let output = Fixture::new().run("setup --help").await;
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("--migrations-dir"));
    for flag in ["--skip-evaluators", "--evaluators", "--evaluator-package-"] {
        assert!(!help.contains(flag), "setup still advertises {flag}");
    }
}

#[tokio::test]
async fn selector_cli_accepts_exact_pins_on_evaluator_operations() {
    let selector = format!("{EVALUATOR}@v1:{KEY}");
    check(Expected::Database,&[
        &format!("evaluator {selector} show"),
        &format!("evaluator {selector} collection list"),
        &format!("evaluator {selector} test --input {{}}"),
        &format!("evaluator {selector} visibility-history"),
        &format!("evaluator {selector} set-state disabled --state-reason incident"),
        &format!("evaluator publisher-key KEY --namespace vigilo contain-compromise --reason issue --version {selector}"),
    ]).await;
}

#[tokio::test]
async fn selector_cli_rejects_invalid_pins_before_configuration() {
    check(Expected::UsageError,&[
        &format!("evaluator {EVALUATOR}@ show"),
        &format!("evaluator {EVALUATOR}@v1:bad collection list"),
        &format!("evaluator {EVALUATOR}@v2:{KEY} show"),
        &format!("evaluator {EVALUATOR}@v1:{} show",KEY.to_uppercase()),
        &format!("evaluator {EVALUATOR}@v1:{KEY}@v1:{KEY} test --input {{}}"),
        &format!("evaluator {EVALUATOR}@{KEY} set-state disabled --state-reason incident"),
        &format!("evaluator publisher-key KEY --namespace vigilo contain-compromise --reason issue --version {EVALUATOR}@v1:bad"),
    ]).await;
}

#[tokio::test]
async fn transfer_lock_operands_reach_deployment_preflight() {
    check_preflight(
        &[],
        &[
            "run lock --profile {} --output locked.yaml",
            "run lock --profile-file input.json --output locked.json",
        ],
    )
    .await;
}

#[tokio::test]
async fn transfer_export_operands_reach_deployment_preflight() {
    check_preflight(
        &[],
        &[
            "evaluator export --profile {} --to-dir bundle",
            "evaluator export --profile-file input.json --to-dir bundle --include-cases",
            &format!("evaluator export --case-source {EVALUATOR}@v1:{KEY} --include-cases --to-dir bundle"),
            &format!("evaluator export --profile-file input.json --case-source {EVALUATOR}@v1:{KEY} --include-cases --to-dir bundle"),
        ],
    )
    .await;
}

#[tokio::test]
async fn transfer_import_operands_reach_deployment_preflight() {
    check_preflight(
        &[],
        &[&format!(
            "evaluator import --from-dir bundle --expected-digest {KEY}"
        )],
    )
    .await;
}

#[tokio::test]
async fn transfer_rejects_ambiguous_inputs_before_deployment() {
    let import = "evaluator import --from-dir bundle --expected-digest";
    check_preflight(
        &[
            "run lock --output lock",
            "run lock --profile {}",
            "run lock --profile {} --profile-file input.json --output lock",
            "run lock --profile {} --output lock --output other",
            "run ID lock --profile {} --output lock",
            "evaluator export --to-dir bundle",
            "evaluator export --profile {}",
            "evaluator export --profile-file input.json --profile {} --to-dir bundle",
            "evaluator E export --profile {} --to-dir bundle",
            "evaluator export --case-source E --include-cases --to-dir bundle",
            &format!("evaluator export --case-source {EVALUATOR}@v1:{KEY} --to-dir bundle"),
            &format!(
                "evaluator export --case-source {EVALUATOR}@v1:bad --include-cases --to-dir bundle"
            ),
            "evaluator import --from-dir bundle",
            &format!("evaluator import --expected-digest {KEY}"),
            &format!("{import} {}", &KEY[..63]),
            &format!("{import} {KEY}a"),
            &format!("{import} {}", KEY.to_uppercase()),
            &format!("{import} v1:{KEY}"),
            &format!("{import} {KEY} --expected-digest {KEY}"),
            &format!("{import} {KEY} --namespace other"),
            &format!("{import} {KEY} --trust-bundle"),
        ],
        &[],
    )
    .await;
}

#[tokio::test]
async fn transfer_lock_help_exposes_canonical_inputs() {
    transfer_help(&[("run lock", &["--profile ", "--profile-file", "--output "])]).await;
}

#[tokio::test]
async fn transfer_export_help_exposes_canonical_inputs() {
    transfer_help(&[(
        "evaluator export",
        &[
            "--profile ",
            "--profile-file",
            "--to-dir",
            "--include-cases",
            "--case-source",
        ],
    )])
    .await;
}

#[tokio::test]
async fn transfer_import_help_exposes_canonical_inputs() {
    transfer_help(&[("evaluator import", &["--from-dir", "--expected-digest"])]).await;
}

async fn transfer_help(commands: &[(&str, &[&str])]) {
    let fixture = Fixture::new();
    let mut failures = Vec::new();
    for (command, flags) in commands {
        for line in [
            format!("{command} -h"),
            format!("{command} --help"),
            command.replacen(' ', " help ", 1),
        ] {
            let output = fixture.run(&line).await;
            let help = String::from_utf8_lossy(&output.stdout);
            if !output.status.success()
                || !help.contains(&format!("Usage: vigilo {command} "))
                || !flags.iter().all(|flag| help.contains(flag))
            {
                failures.push(line);
            }
        }
    }
    assert!(failures.is_empty(), "missing help: {failures:?}");
}

#[tokio::test]
async fn transfer_export_bounds_explicit_source_count_before_deployment() {
    let source = format!(" --case-source {EVALUATOR}@v1:{KEY}");
    let command = format!(
        "evaluator export --include-cases --to-dir bundle{}",
        source.repeat(64)
    );
    check_preflight(&[&format!("{command}{source}")], &[&command]).await;
}

#[tokio::test]
async fn transfer_verification_and_import_use_canonical_help() {
    let fixture = Fixture::new();
    for command in ["import", "verify-transfer"] {
        for line in [
            format!("evaluator {command} -h"),
            format!("evaluator {command} --help"),
            format!("help evaluator {command}"),
            format!("evaluator help {command}"),
        ] {
            let output = fixture.run(&line).await;
            assert!(output.status.success(), "{line}");
            let help = String::from_utf8(output.stdout).unwrap();
            assert!(
                help.contains(&format!(
                    "vigilo evaluator {command} --from-dir <DIR> --expected-digest <HEX>"
                )) || help.contains(&format!(
                    "vigilo evaluator {command} [OPTIONS] --from-dir <DIR> --expected-digest <HEX>"
                )),
                "{help}"
            );
            assert_eq!(
                help.contains("--publisher-key"),
                command == "verify-transfer"
            );
            assert_eq!(help.contains("--config"), command == "import");
        }
    }
    for line in [
        format!(
            "evaluator verify-transfer --from-dir bundle --expected-digest {KEY} --publisher-key bad"
        ),
        format!(
            "--config System.toml evaluator verify-transfer --from-dir bundle --expected-digest {KEY}"
        ),
        format!("evaluator E import --from-dir bundle --expected-digest {KEY}"),
        format!(
            "evaluator import --from-dir bundle --expected-digest {KEY} --publisher-key fixture=key.pem"
        ),
    ] {
        assert_eq!(fixture.run(&line).await.status.code(), Some(2), "{line}");
    }
}

#[tokio::test]
async fn official_install_routes_only_writes_to_the_operator() {
    check(
        Expected::Database,
        &[
            "evaluator official E install",
            "evaluator official install --latest-compatible image-exact",
            "--config System.toml evaluator official install --all",
        ],
    )
    .await;
    check(
        Expected::UsageError,
        &[
            "evaluator official show",
            "evaluator official E list",
            "evaluator official list --cursor invalid",
            "evaluator official list --snapshot invalid",
            "evaluator official search BLANK",
            "evaluator official other/image-exact:0.1.0 show",
            "evaluator official install --all --evaluator-package-max-files 0",
            "--config missing evaluator official list",
            "evaluator official install --all --dry-run --config missing",
        ],
    )
    .await;
}

#[tokio::test]
async fn official_offline_reads_ignore_deployment_environment() {
    let fixture = Fixture::new();
    let pin = format!("v1.{}", "A".repeat(86));
    for path in [
        "list",
        "search image",
        "version list --name image-exact",
        "E show",
        "E install --dry-run",
        "install --all --dry-run",
        "install --latest-compatible image-exact --dry-run",
    ] {
        let line = format!("evaluator official {path} --from-dir . --snapshot {pin}");
        let result = fixture
            .run_with_env(
                &line,
                &[
                    ("VIGILO_SYSTEM_CONFIG", "missing"),
                    ("DATABASE_MAX_CONNECTIONS", "invalid"),
                ],
            )
            .await;
        let error = String::from_utf8_lossy(&result.stderr);
        assert_eq!(result.status.code(), Some(1), "{line}: {error}");
        assert!(
            error.contains("directory trust") || error.contains("mirror"),
            "{line}: {error}"
        );
        assert!(result.stdout.is_empty());
    }
}

#[tokio::test]
async fn official_read_help_has_one_standalone_definition() {
    let fixture = Fixture::new();
    for path in ["list", "search", "version list", "show"] {
        let canonical = fixture
            .run(&format!("evaluator official {path} --help"))
            .await;
        assert!(canonical.status.success());
        for form in [
            format!("help evaluator official {path}"),
            format!("evaluator help official {path}"),
            format!("evaluator official help {path}"),
        ] {
            let help = fixture.run(&form).await;
            assert!(help.status.success(), "{form}");
            assert_eq!(
                String::from_utf8_lossy(&help.stdout),
                String::from_utf8_lossy(&canonical.stdout),
                "{form}"
            );
        }
        let short = fixture.run(&format!("evaluator official {path} -h")).await;
        assert!(short.status.success());
        let help = String::from_utf8(short.stdout).unwrap();
        assert!(help.contains("--snapshot") && !help.contains("--config"));
    }
}

#[tokio::test]
async fn official_route_distinguishes_deployment_values_and_install_help() {
    let fixture = Fixture::new();
    for line in [
        "--config official help evaluator",
        "--database-url official evaluator help",
    ] {
        let output = fixture.run(line).await;
        assert!(output.status.success(), "{line}: {output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("Manage system evaluators"));
    }
    for line in [
        "--config missing evaluator official install --help",
        "--config missing evaluator official E install -h",
    ] {
        let output = fixture.run(line).await;
        assert!(output.status.success(), "{line}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout)
                .contains("vigilo evaluator official <ID> install")
        );
    }
}

#[tokio::test]
async fn setup_rejects_install_options_before_deployment() {
    check(
        Expected::UsageError,
        &[
            "setup --skip-evaluators",
            "setup --evaluators 2026.01.01.1",
            "setup --evaluator-package-max-archive-bytes 1",
            "setup --evaluator-package-max-wasm-bytes 1",
            "setup --evaluator-package-max-readme-bytes 1",
            "setup --evaluator-package-max-asset-bytes 1",
            "setup --evaluator-package-max-documentation-bytes 1",
            "setup --evaluator-package-max-files 1",
        ],
    )
    .await;
    let result = Fixture::new()
        .run_with_env("setup", &[("VIGILO_EVALUATOR_PACKAGE_MAX_FILES", "bad")])
        .await;
    assert_eq!(result.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&result.stderr).contains("DATABASE_URL"));
}
