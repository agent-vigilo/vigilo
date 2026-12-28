//! Process contracts for local source evaluators. Discovery deliberately has no
//! toolchain, deployment or fixtures. The opt-in Wasm tests use trusted source
//! copies and an offline Cargo cache in a disposable workspace.

use std::{
    fs,
    path::Path,
    process::Output,
    time::Duration,
};

use serde_json::Value;
use tokio::{
    process::Command,
    time::timeout,
};

const GENERATED: &str = "970d6049-6d22-8926-88d1-22a3385f0ba0";
const SUPPLIED: &str = "00000000-0000-4000-8000-000000000001";
const RELEASE: &str = "vigilo/image-exact:0.1.0";

fn sources() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    for (name, body) in [
        (
            "Vigilo.toml",
            r#"[package]
manifest = "Cargo.toml"
[profile.dev]
wasm = "wasm32-wasip2/debug/example.wasm"
[[cases.collections]]
name = "zeta"
files = ["first.jsonl"]
[[cases.collections]]
name = "alpha"
files = ["second.jsonl"]
"#,
        ),
        (
            "first.jsonl",
            r#"{"task_type":"classification","input":{"message":"Hello"},"expected":"private-answer"}"#,
        ),
        (
            "second.jsonl",
            r#"{"id":"00000000-0000-4000-8000-000000000001","task_type":"edit","input":{}}"#,
        ),
    ] {
        fs::write(root.path().join(name), format!("{body}\n")).unwrap();
    }
    root
}

fn command(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_vigilo"));
    cmd.current_dir(root)
        .env_clear()
        .kill_on_drop(true)
        .env("NO_COLOR", "1")
        .env("TOKIO_WORKER_THREADS", "1");
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        cmd.env("LLVM_PROFILE_FILE", profile);
    }
    cmd
}

fn deployment(cmd: &mut Command) {
    cmd.env("VIGILO_SYSTEM_CONFIG", "deployment-sentinel.toml")
        .env("VIGILO_EVALUATOR_HTTP_CONFIG", "unavailable-policy.json")
        .env(
            "DATABASE_URL",
            "postgres://private-canary@127.0.0.1:1/unavailable",
        )
        .env("DATABASE_MAX_CONNECTIONS", "invalid-deployment-value")
        .env("VIGILO_EVALUATOR_HTTP_POLICY_MAX_AGE_SECONDS", "0");
}

async fn run(cmd: &mut Command, args: &[&str], seconds: u64) -> Output {
    timeout(Duration::from_secs(seconds), cmd.args(args).output())
        .await
        .unwrap_or_else(|_| panic!("timed out running {args:?}"))
        .unwrap()
}

async fn probe(root: &Path, args: &[&str], code: i32) -> Output {
    let mut cmd = command(root);
    deployment(&mut cmd);
    let out = run(&mut cmd, args, 15).await;
    assert_eq!(out.status.code(), Some(code), "{args:?}: {out:?}");
    for bytes in [&out.stderr, &out.stdout] {
        let text = String::from_utf8_lossy(bytes);
        for forbidden in [
            "private-canary",
            "invalid-deployment-value",
            "deployment-sentinel.toml",
            "private-answer",
        ] {
            assert!(!text.contains(forbidden), "{args:?}: {text}");
        }
    }
    out
}

fn data(output: &Output) -> Value {
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(value["data"].is_object(), "{value}");
    value["data"].clone()
}

#[tokio::test]
async fn published_test_still_requires_a_release_and_uses_deployment_configuration() {
    let root = sources();
    for line in [
        "--config dev help evaluator",
        "--database-url dev evaluator help",
    ] {
        let args: Vec<_> = line.split_ascii_whitespace().collect();
        let out = run(&mut command(root.path()), &args, 15).await;
        assert!(out.status.success(), "{line}: {out:?}");
        assert!(String::from_utf8_lossy(&out.stdout).contains("Manage system evaluators"));
    }
    let mut cmd = command(root.path());
    cmd.env("VIGILO_SYSTEM_CONFIG", "deployment-sentinel.toml");
    let out = run(
        &mut cmd,
        &["evaluator", RELEASE, "test", "--input", "{}"],
        15,
    )
    .await;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("deployment-sentinel.toml"));
    for args in [
        &["evaluator", "test", "--input", "{}"][..],
        &["evaluator", ".", "test", "--input", "{}"],
    ] {
        let out = run(&mut command(root.path()), args, 15).await;
        assert_eq!(out.status.code(), Some(2), "{out:?}");
    }
}

async fn local_help(root: &Path, line: &str) -> String {
    let mut cmd = command(root);
    deployment(&mut cmd);
    cmd.env("VIGILO_WASM_FUEL_PER_EVALUATION", "invalid-fuel-sentinel");
    let args: Vec<_> = line.split_ascii_whitespace().collect();
    let out = run(&mut cmd, &args, 15).await;
    assert_eq!(out.status.code(), Some(0), "{line}: {out:?}");
    assert!(out.stderr.is_empty(), "{line}: {out:?}");
    let help = String::from_utf8(out.stdout).unwrap();
    for forbidden in [
        "--config",
        "VIGILO_SYSTEM_CONFIG",
        "VIGILO_WASM_",
        "sentinel",
        "private-canary",
    ] {
        assert!(!help.contains(forbidden), "{line} exposed {forbidden}");
    }
    help
}

#[tokio::test]
async fn dev_help_matches_the_canonical_evaluator_description() {
    let root = sources();
    let parent = run(&mut command(root.path()), &["evaluator", "--help"], 15).await;
    let parent = String::from_utf8(parent.stdout).unwrap();
    let description = "Inspect and test an evaluator from local source without a deployment";
    assert!(
        parent
            .lines()
            .any(|line| line.trim_start().starts_with("dev ") && line.contains(description))
    );
    for line in [
        "evaluator dev -h",
        "evaluator dev --help",
        "help evaluator dev",
        "evaluator help dev",
    ] {
        let help = local_help(root.path(), line).await;
        assert_eq!(help.lines().next(), Some(description), "{line}");
    }
}

#[tokio::test]
async fn dev_help_is_isolated_with_presentation_options() {
    let root = sources();
    let dir = root.path();
    let short = local_help(dir, "evaluator dev -h").await;
    let long = local_help(dir, "evaluator dev --help").await;
    assert_ne!(short, long);
    for flags in [
        "-q",
        "-vv",
        "-f json",
        "--output-format=toon",
        "--quiet --verbose",
        "-q -f toon",
    ] {
        for line in [
            format!("{flags} help evaluator dev"),
            format!("{flags} evaluator help dev"),
            format!("evaluator {flags} help dev"),
        ] {
            assert_eq!(local_help(dir, &line).await, long, "{line}");
        }
        for prefix in [
            format!("{flags} evaluator dev"),
            format!("evaluator {flags} dev"),
            format!("evaluator dev {flags}"),
        ] {
            for (flag, expected) in [("-h", &short), ("--help", &long)] {
                let line = format!("{prefix} {flag}");
                assert_eq!(&local_help(dir, &line).await, expected, "{line}");
            }
        }
    }
}

#[tokio::test]
async fn dev_help_does_not_replace_ancestor_help() {
    let root = sources();
    for prefix in [vec!["--help"], vec!["evaluator", "-h"]] {
        let parent = run(&mut command(root.path()), &prefix, 15).await;
        let mut args = prefix;
        if args.len() == 1 {
            args.push("evaluator");
        }
        args.push("dev");
        let out = run(&mut command(root.path()), &args, 15).await;
        assert!(out.status.success());
        assert_eq!(out.stdout, parent.stdout);
    }
}

#[tokio::test]
async fn dev_help_is_local_and_describes_the_source_contract() {
    let root = sources();
    let out = probe(root.path(), &["evaluator", "dev", "--help"], 0).await;
    let text = String::from_utf8(out.stdout).unwrap();
    for word in [
        "vigilo evaluator dev",
        "<SOURCE>",
        "--input",
        "--input-file",
        "--collection",
        "--all-collections",
        "--list-cases",
        "--release",
        "--profile",
        "--namespace",
        "--wasm-timeout-ms",
    ] {
        assert!(text.contains(word), "missing {word} in {text}");
    }
    assert!(!text.contains("--config"));
}

#[tokio::test]
async fn valid_build_options_reach_local_source_validation_before_cargo() {
    let missing = tempfile::tempdir().unwrap();
    for args in [
        &["--release", "--namespace", "example"][..],
        &["--profile", "custom"],
        &["--input", "{}"],
    ] {
        let mut words = vec!["evaluator", "dev", "."];
        words.extend_from_slice(args);
        let out = probe(missing.path(), &words, 1).await;
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("Vigilo.toml"),
            "{out:?}"
        );
    }
}

#[tokio::test]
async fn dev_rejects_deployment_flags_and_conflicting_selectors() {
    let root = sources();
    // A rejected unknown command must never count as a passing validation test.
    probe(root.path(), &["evaluator", "dev", "--help"], 0).await;
    for line in [
        "evaluator dev",
        "evaluator vigilo/image-exact:0.1.0 dev .",
        "evaluator dev . --release --profile dev",
        "evaluator dev . --input {} --input-file first.jsonl",
        "evaluator dev . --input {} --collection zeta",
        "evaluator dev . --input-file first.jsonl --all-collections",
        "evaluator dev . --collection zeta --all-collections",
        "evaluator dev . --list-cases",
        "evaluator dev . --collection zeta --cursor x",
        "evaluator dev . --all-collections --list-cases --limit 0",
        "evaluator dev . --wasm-timeout-ms 0",
        "--config missing.toml evaluator dev .",
        "evaluator dev . --config missing.toml",
        "--database-url dev evaluator dev .",
        "--evaluator-http-config missing.json evaluator dev .",
    ] {
        let args: Vec<_> = line.split_ascii_whitespace().collect();
        let out = probe(root.path(), &args, 2).await;
        assert!(out.stdout.is_empty() && !out.stderr.is_empty(), "{line}");
    }
}

#[tokio::test]
async fn discovery_needs_no_build_and_preserves_order_identity_and_selection() {
    let root = sources();
    let all = [
        "evaluator",
        "dev",
        ".",
        "--all-collections",
        "--list-cases",
        "--limit",
        "1",
    ];
    let first = data(&probe(root.path(), &all, 0).await);
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["items"][0]["id"], GENERATED);
    let cursor = first["next"].as_str().unwrap();
    assert!(!cursor.is_empty());
    let mut next = all.to_vec();
    next.extend(["--cursor", cursor]);
    let last = data(&probe(root.path(), &next, 0).await);
    assert_eq!(last["items"].as_array().unwrap().len(), 1);
    assert_eq!(last["items"][0]["id"], SUPPLIED);
    assert!(last["next"].is_null());
    let one = [
        "evaluator",
        "dev",
        ".",
        "--collection",
        "alpha",
        "--list-cases",
    ];
    let selected = data(&probe(root.path(), &one, 0).await);
    assert_eq!(selected["items"].as_array().unwrap().len(), 1);
    assert_eq!(selected["items"][0]["id"], SUPPLIED);
    let mut wrong = one.to_vec();
    wrong.extend(["--cursor", cursor]);
    probe(root.path(), &wrong, 1).await;
    fs::write(
        root.path().join("first.jsonl"),
        "{\"task_type\":\"changed\",\"input\":{}}\n",
    )
    .unwrap();
    probe(root.path(), &next, 1).await;
    assert!(!root.path().join("target").exists());
}

#[tokio::test]
async fn discovery_supports_quiet_toon_in_each_global_flag_position() {
    let root = sources();
    for line in [
        "-q -f toon evaluator dev . --all-collections --list-cases",
        "evaluator -q -f toon dev . --all-collections --list-cases",
        "evaluator dev . --all-collections --list-cases -q -f toon",
    ] {
        let args: Vec<_> = line.split_ascii_whitespace().collect();
        let out = probe(root.path(), &args, 0).await;
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(
            out.stderr.is_empty()
                && text.starts_with("data:")
                && text.contains(GENERATED)
                && text.contains(SUPPLIED),
            "{text}"
        );
    }
}

async fn rejected_source(root: &Path, message: &str) {
    let out = probe(
        root,
        &["evaluator", "dev", ".", "--all-collections", "--list-cases"],
        1,
    )
    .await;
    assert!(out.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(message),
        "{out:?}"
    );
}

#[tokio::test]
async fn source_rules_reject_private_case_files() {
    let root = sources();
    let dir = root.path();
    fs::create_dir(dir.join("Dev")).unwrap();
    fs::rename(dir.join("first.jsonl"), dir.join("Dev/first.jsonl")).unwrap();
    let manifest = dir.join("Vigilo.toml");
    let text = fs::read_to_string(&manifest).unwrap();
    fs::write(manifest, text.replace("first.jsonl", "Dev/first.jsonl")).unwrap();
    rejected_source(dir, "dev/ is reserved").await;
}

async fn rejected_asset(path: &str, reason: &str) {
    let root = sources();
    let dir = root.path();
    fs::create_dir(dir.join("dev")).unwrap();
    fs::write(dir.join("dev/observed.png"), b"private").unwrap();
    let case = serde_json::json!({"task_type":"edit","input":{},"assets":{"expected":{"reference":{"path":path,"media_type":"image/png"}}}});
    fs::write(dir.join("first.jsonl"), format!("{case}\n")).unwrap();
    rejected_source(dir, reason).await;
    // A selected asset cannot alias a case file in an unselected collection.
    probe(
        dir,
        &[
            "evaluator",
            "dev",
            ".",
            "--collection",
            "zeta",
            "--list-cases",
        ],
        1,
    )
    .await;
    probe(
        dir,
        &[
            "evaluator",
            "dev",
            ".",
            "--collection",
            "alpha",
            "--list-cases",
        ],
        0,
    )
    .await;
}

#[tokio::test]
async fn source_rules_reject_private_assets() {
    rejected_asset("dev/observed.png", "dev/ is reserved").await;
}

#[tokio::test]
async fn source_rules_reserve_all_case_files_and_package_members() {
    rejected_asset("second.jsonl", "asset overlaps case file").await;
    rejected_asset("Vigilo.toml", "reserved or conflicting case path").await;
}

#[tokio::test]
async fn source_rules_bound_distinct_tasks_across_selected_collections() {
    let root = sources();
    let dir = root.path();
    let rows = |n| {
        (0..n)
            .map(|i| {
                format!(
                    "{}\n",
                    serde_json::json!({"task_type":format!("task_{i}"),"input":{}})
                )
            })
            .collect::<String>()
    };
    let all = ["evaluator", "dev", ".", "--all-collections", "--list-cases"];
    let one = [
        "evaluator",
        "dev",
        ".",
        "--collection",
        "zeta",
        "--list-cases",
    ];
    let first = dir.join("first.jsonl");
    fs::write(&first, rows(63)).unwrap();
    probe(dir, &all, 0).await;
    fs::write(&first, rows(64)).unwrap();
    probe(dir, &one, 0).await;
    rejected_source(dir, "64 task types").await;
    fs::write(&first, rows(65)).unwrap();
    probe(dir, &one, 1).await;
}

#[tokio::test]
async fn discovery_rejects_duplicate_cases_and_unknown_collections() {
    let root = sources();
    let all = ["evaluator", "dev", ".", "--all-collections", "--list-cases"];
    probe(root.path(), &all, 0).await;
    probe(
        root.path(),
        &[
            "evaluator",
            "dev",
            ".",
            "--collection",
            "missing",
            "--list-cases",
        ],
        1,
    )
    .await;
    fs::copy(
        root.path().join("first.jsonl"),
        root.path().join("second.jsonl"),
    )
    .unwrap();
    let out = probe(root.path(), &all, 1).await;
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("first.jsonl") && err.contains("second.jsonl"),
        "{err}"
    );
}

#[cfg(feature = "evaluator-abi-fixtures")]
#[path = "evaluator_dev/offline.rs"]
mod offline;

/// An accepted connection stays queued even after the child exits. Inspect the
/// queue directly so a slow test host cannot turn a short sleep into a pass.
#[cfg(feature = "evaluator-http-services")]
#[tokio::test]
async fn discovery_does_not_connect_to_a_configured_database() {
    use std::net::{
        TcpListener,
        TcpStream,
    };
    let root = sources();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let control = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap().1, control.local_addr().unwrap());
    fs::write(
        root.path().join("System.toml"),
        r#"[services.database]
url_env = "DATABASE_URL"
[services.messaging]
url_env = "MESSAGING_URL"
[services.storage.runs]
binding_file = "storage.toml"
[services.storage.registry]
binding_file = "storage.toml"
"#,
    )
    .unwrap();
    fs::write(
        root.path().join("storage.toml"),
        format!(
            r#"adapter = "s3"
alias = "fixture-storage"
bucket = "fixture-bucket"
prefix = "runs"
region = "us-east-1"
endpoint = "http://{addr}"
allow_http = true
path_style = true
"#
        ),
    )
    .unwrap();
    for (line, code) in [
        ("evaluator dev . --all-collections --list-cases", 0),
        ("evaluator dev . --collection missing --list-cases", 1),
        ("--config System.toml evaluator dev .", 2),
    ] {
        let mut cmd = command(root.path());
        cmd.env("DATABASE_URL", format!("postgres://operator@{addr}/vigilo"))
            .env("MESSAGING_URL", format!("amqp://operator@{addr}"))
            .env("VIGILO_SYSTEM_CONFIG", "System.toml");
        let args: Vec<_> = line.split_ascii_whitespace().collect();
        let out = run(&mut cmd, &args, 15).await;
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "{line}"
        );
        assert_eq!(out.status.code(), Some(code), "{out:?}");
        if code == 0 {
            assert_eq!(data(&out)["items"].as_array().unwrap().len(), 2);
        }
    }
}

#[tokio::test]
async fn dev_help_and_deployment_rejections_ignore_poisoned_environment() {
    let root = sources();
    for args in [
        ["help", "evaluator", "dev"],
        ["evaluator", "help", "dev"],
        ["evaluator", "dev", "-h"],
    ] {
        let out = probe(root.path(), &args, 0).await;
        let help = String::from_utf8(out.stdout).unwrap();
        assert!(
            help.contains("vigilo evaluator dev") && !help.contains("--config"),
            "{help}"
        );
    }
    for line in [
        "--config missing.toml evaluator dev .",
        "--database-url dev evaluator dev .",
        "evaluator --config missing.toml dev .",
        "--config missing.toml help evaluator dev",
        "evaluator --config missing.toml help dev",
        "--database-url dev help evaluator dev",
    ] {
        let words: Vec<_> = line.split_ascii_whitespace().collect();
        let out = probe(root.path(), &words, 2).await;
        let diagnostic = String::from_utf8_lossy(&out.stderr);
        assert!(
            !diagnostic.contains("--evaluator-http-policy-max-age-seconds"),
            "{line}: {diagnostic}"
        );
    }
}

#[tokio::test]
async fn dev_as_an_option_value_does_not_select_local_execution() {
    let root = sources();
    for line in [
        "--config dev help evaluator",
        "--database-url dev evaluator help",
    ] {
        let args: Vec<_> = line.split_ascii_whitespace().collect();
        let out = run(&mut command(root.path()), &args, 15).await;
        assert!(out.status.success(), "{line}: {out:?}");
        assert!(String::from_utf8_lossy(&out.stdout).contains("Manage system evaluators"));
    }
    let mut cmd = command(root.path());
    cmd.env("VIGILO_SYSTEM_CONFIG", "deployment-sentinel.toml");
    let out = run(
        &mut cmd,
        &["--control-database-alias", "dev", "evaluator", "list"],
        15,
    )
    .await;
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("deployment-sentinel.toml"));
}
