//! Real Rust/WASI regression tests. Source edits stay inside a temporary
//! checkout, and the offline build uses only locally installed dependencies.

use serde_json::json;

use super::*;

fn toolchain(cmd: &mut Command) {
    for key in [
        "PATH",
        "HOME",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "RUSTUP_TOOLCHAIN",
        "USERPROFILE",
        "SystemRoot",
        "TEMP",
        "TMP",
    ] {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    cmd.env("CARGO_NET_OFFLINE", "true");
}

async fn image_source() -> (tempfile::TempDir, std::path::PathBuf) {
    let checkout = tempfile::tempdir().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let source = checkout.path().join("evaluators/image-exact");
    let wit = "vigilo/wit/evaluator/v1.0.0/evaluator.wit";
    fs::create_dir_all(checkout.path().join(wit).parent().unwrap()).unwrap();
    fs::copy(repo.join(wit), checkout.path().join(wit)).unwrap();
    fs::create_dir_all(source.join("src")).unwrap();
    for path in [
        "Vigilo.toml",
        "Cargo.toml",
        "src/lib.rs",
        "src/decode.rs",
        "example-input.json",
    ] {
        fs::copy(
            repo.join("evaluators/image-exact").join(path),
            source.join(path),
        )
        .unwrap();
    }
    // Resolve the standalone crate from the workspace's locked versions before
    // requiring frozen builds. No deployment variables are supplied to Cargo.
    fs::copy(repo.join("Cargo.lock"), source.join("Cargo.lock")).unwrap();
    let mut cargo = Command::new(env!("CARGO"));
    cargo.current_dir(&source).env_clear().kill_on_drop(true);
    toolchain(&mut cargo);
    let setup = run(
        &mut cargo,
        &[
            "metadata",
            "--offline",
            "--format-version",
            "1",
            "--filter-platform",
            "wasm32-wasip2",
        ],
        60,
    )
    .await;
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    // Fail the build if the CLI passes deployment credentials to native code.
    fs::write(
        source.join("build.rs"),
        r#"fn main() {
        for name in ["DATABASE_URL", "VIGILO_SYSTEM_CONFIG", "VIGILO_EVALUATOR_HTTP_CONFIG", "CARGO_REGISTRIES_PRIVATE_TOKEN", "MESSAGING_URL", "AWS_SECRET_ACCESS_KEY"] {
            assert!(std::env::var_os(name).is_none(), "inherited {name}");
        }
    }"#,
    )
    .unwrap();
    (checkout, source)
}

async fn dev(source: &Path, flags: &[&str], code: i32) -> Output {
    let mut cmd = command(source);
    toolchain(&mut cmd);
    deployment(&mut cmd);
    cmd.args(["evaluator", "dev", "."]);
    let output = run(&mut cmd, flags, 660).await;
    assert_eq!(output.status.code(), Some(code), "{flags:?}: {output:?}");
    output
}

#[tokio::test]
async fn sample_builds_offline_and_a_failed_edit_cannot_run_stale_wasm() {
    let (_checkout, source) = image_source().await;
    let lock = fs::read(source.join("Cargo.lock")).unwrap();
    for flags in [&[][..], &["--input-file", "example-input.json"]] {
        let result = data(&dev(&source, flags, 0).await);
        assert_eq!(result["local"], true);
        assert_eq!(result["evaluator"], RELEASE);
        assert_eq!(result["profile"], "dev");
        assert_eq!(result["output"]["outcome"]["kind"], "completed");
    }
    let mut sample: Value =
        serde_json::from_slice(&fs::read(source.join("example-input.json")).unwrap()).unwrap();
    use base64::{
        Engine,
        engine::general_purpose::STANDARD,
    };
    let different = fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../evaluators/image-exact/cases/images/source.png"),
    )
    .unwrap();
    sample["response"]["base64"] = json!(STANDARD.encode(different));
    let inline = sample.to_string();
    let result = data(
        &dev(
            &source,
            &["--input", &inline, "--wasm-max-concurrent-evaluations", "1"],
            0,
        )
        .await,
    );
    assert_eq!(
        result["output"]["outcome"]["value"],
        json!({"kind":"binary","value":false})
    );
    let toon = dev(&source, &["-q", "-f", "toon"], 0).await;
    assert!(toon.stderr.is_empty());
    let text = String::from_utf8(toon.stdout).unwrap();
    assert!(
        text.starts_with("data:") && text.contains(RELEASE) && text.contains("completed"),
        "{text}"
    );
    for flags in [
        &["--namespace", "other"][..],
        &["--wasm-fuel-per-evaluation", "1"],
        &["--input", "{}"],
    ] {
        let rejected = dev(&source, flags, 1).await;
        assert!(rejected.stdout.is_empty());
    }
    fs::write(
        source.join("src/lib.rs"),
        r#"compile_error!("intentional-draft-error");"#,
    )
    .unwrap();
    let out = dev(&source, &[], 1).await;
    assert!(String::from_utf8_lossy(&out.stderr).contains("intentional-draft-error"));
    assert_eq!(fs::read(source.join("Cargo.lock")).unwrap(), lock);
}

#[tokio::test]
async fn collection_asserts_a_negative_measurement_and_rejects_bad_fixtures() {
    let (_checkout, source) = image_source().await;
    let images =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../evaluators/image-exact/cases/images");
    fs::create_dir(source.join("dev")).unwrap();
    fs::create_dir(source.join("cases")).unwrap();
    for name in ["source.png", "clockwise.png"] {
        fs::copy(images.join(name), source.join("cases").join(name)).unwrap();
    }
    fs::copy(images.join("source.png"), source.join("dev/observed.png")).unwrap();
    let case = json!({"id":SUPPLIED,"task_type":"image_edit","input":{},"assets":{
        "input":{"source":{"path":"cases/source.png","media_type":"image/png"}},
        "expected":{"reference":{"path":"cases/clockwise.png","media_type":"image/png"}}
    }});
    fs::write(source.join("cases/rotation.jsonl"), format!("{case}\n")).unwrap();
    let fixture = source.join("dev/rotation.jsonl");
    let row = json!({"case_id":SUPPLIED,"actual":{},
        "response":{"path":"observed.png","content_type":"image/png"},
        "expect":{"kind":"completed","value":{"kind":"binary","value":false}}});
    fs::write(&fixture, format!("{row}\n")).unwrap();
    let flags = [
        "--collection",
        "rotation",
        "--wasm-max-concurrent-evaluations",
        "1",
    ];
    let result = data(&dev(&source, &flags, 0).await);
    assert_eq!(result["passed"], 1);
    assert_eq!(result["failed"], 0);
    assert_eq!(result["complete"], true);
    let mut mismatch = row.clone();
    mismatch["expect"]["value"]["value"] = json!(true);
    fs::write(&fixture, format!("{mismatch}\n")).unwrap();
    let out = dev(&source, &flags, 1).await;
    assert!(
        String::from_utf8_lossy(&out.stdout).contains(SUPPLIED)
            || String::from_utf8_lossy(&out.stderr).contains(SUPPLIED)
    );
    let summary = data(&out);
    assert_eq!(summary["passed"], 0);
    assert_eq!(summary["failed"], 1);
    assert_eq!(summary["complete"], false);
    assert_eq!(summary["failure"]["category"], "mismatch");
    assert_eq!(summary["failure"]["observed"]["value"]["value"], false);
    assert_eq!(summary["failure"]["expected"]["value"]["value"], true);
    assert!(!summary.to_string().contains("observed.png"));
    // An observed response cannot double as a published expected asset.
    let mut private = case.clone();
    private["assets"]["expected"]["reference"]["path"] = json!("dev/observed.png");
    let file = source.join("cases/rotation.jsonl");
    fs::write(&file, format!("{private}\n")).unwrap();
    let summary = data(&dev(&source, &flags, 1).await);
    assert_eq!(summary["passed"], 0);
    assert_eq!(summary["failure"]["category"], "source");
    assert!(!summary.to_string().contains("observed.png"));
    fs::write(file, format!("{case}\n")).unwrap();
    let mut escape = row.clone();
    escape["response"]["path"] = json!("../cases/source.png");
    let mut wrong = row.clone();
    wrong["case_id"] = json!(GENERATED);
    let mut extra = row.clone();
    extra["unexpected"] = json!(1);
    let mut ambiguous = row.clone();
    ambiguous["response"]["body"] = json!("do not disclose");
    for invalid in [
        ambiguous.to_string(),
        row.to_string()
            .replace("\"actual\":{}", "\"actual\":{},\"actual\":{}"),
        String::new(),
        format!("{row}\n{row}\n"),
        escape.to_string(),
        wrong.to_string(),
        extra.to_string(),
    ] {
        fs::write(&fixture, invalid).unwrap();
        let out = dev(&source, &flags, 1).await;
        assert_eq!(data(&out)["complete"], false);
        assert!(!String::from_utf8_lossy(&out.stdout).contains("do not disclose"));
    }
    // A second case file and collection share the images but have distinct IDs.
    let manifest = source.join("Vigilo.toml");
    let text = fs::read_to_string(&manifest).unwrap();
    let (prefix, _) = text.split_once("[[cases.collections]]").unwrap();
    fs::write(&manifest,format!("{prefix}[[cases.collections]]\nname='rotation'\nfiles=['cases/rotation.jsonl']\n[[cases.collections]]\nname='second'\nfiles=['cases/second.jsonl']\n")).unwrap();
    fs::write(
        source.join("cases/second.jsonl"),
        format!("{case}\n").replace(SUPPLIED, GENERATED),
    )
    .unwrap();
    fs::write(
        source.join("dev/second.jsonl"),
        format!("{row}\n").replace(SUPPLIED, GENERATED),
    )
    .unwrap();
    fs::write(&fixture, format!("{row}\n")).unwrap();
    let all = data(&dev(&source, &["--all-collections"], 0).await);
    assert_eq!(all["passed"], 2);
    assert_eq!(all["complete"], true);
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("../cases/source.png", source.join("dev/link.png")).unwrap();
        fs::write(
            &fixture,
            row.to_string().replace("observed.png", "link.png"),
        )
        .unwrap();
        dev(&source, &flags, 1).await;
    }
}

#[tokio::test]
async fn frozen_build_selects_only_the_current_artifact() {
    let (_checkout, source) = image_source().await;
    let lock = fs::read(source.join("Cargo.lock")).unwrap();
    let manifest = fs::read_to_string(source.join("Vigilo.toml")).unwrap();
    let artifact = source.join("target/wasm32-wasip2/debug/image_exact.wasm");
    #[cfg(feature = "evaluator-http-services")]
    let listener = {
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let control = std::net::TcpStream::connect(socket.local_addr().unwrap()).unwrap();
        socket.set_nonblocking(true).unwrap();
        assert_eq!(socket.accept().unwrap().1, control.local_addr().unwrap());
        socket
    };
    let invoke = || async {
        let mut cmd = command(&source);
        toolchain(&mut cmd);
        deployment(&mut cmd);
        #[cfg(feature = "evaluator-http-services")]
        {
            let addr = listener.local_addr().unwrap();
            cmd.env("DATABASE_URL", format!("postgres://operator@{addr}/vigilo"))
                .env("MESSAGING_URL", format!("amqp://operator@{addr}"))
                .env("AWS_ENDPOINT_URL", format!("http://{addr}"));
        }
        cmd.env("AWS_SECRET_ACCESS_KEY", "private-canary")
            .env("RUSTC_WRAPPER", "missing-wrapper")
            .env("CARGO_TARGET_DIR", "wrong-target")
            .env("CARGO_REGISTRIES_PRIVATE_TOKEN", "private-canary");
        let output = run(&mut cmd, &["-vv", "evaluator", "dev", "."], 660).await;
        #[cfg(feature = "evaluator-http-services")]
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        output
    };
    for fresh in [false, true] {
        let out = invoke().await;
        assert!(
            out.stderr.len() < 1024 * 1024,
            "unexpected compiler trace output"
        );
        let log = String::from_utf8_lossy(&out.stderr);
        assert!(artifact.is_file(), "{log}");
        assert!(out.status.success(), "{log}");
        assert_eq!(
            data(&out)["output"]["outcome"]["value"],
            json!({"kind":"binary","value":true})
        );
        assert!(
            log.contains("local evaluator component ready") && log.contains(RELEASE),
            "{log}"
        );
        assert!(log.contains(&format!("fresh={fresh}")), "{log}");
        assert!(!log.contains("private-canary"));
    }
    fs::write(
        source.join("Vigilo.toml"),
        manifest.replace("image_exact.wasm", "other.wasm"),
    )
    .unwrap();
    fs::copy(&artifact, artifact.with_file_name("other.wasm")).unwrap();
    let rejected = invoke().await;
    assert_eq!(rejected.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("artifact path"));
    fs::write(source.join("Vigilo.toml"), manifest).unwrap();
    fs::write(
        source.join("src/lib.rs"),
        r#"compile_error!("intentional-draft-error");"#,
    )
    .unwrap();
    let failed = invoke().await;
    let log = String::from_utf8_lossy(&failed.stderr);
    assert_eq!(failed.status.code(), Some(1));
    assert!(
        log.contains("intentional-draft-error") && !log.contains("component ready"),
        "{log}"
    );
    assert_eq!(fs::read(source.join("Cargo.lock")).unwrap(), lock);
    fs::remove_file(source.join("Cargo.lock")).unwrap();
    let unlocked = invoke().await;
    assert_eq!(unlocked.status.code(), Some(1));
    assert!(!source.join("Cargo.lock").exists());
    assert!(String::from_utf8_lossy(&unlocked.stderr).contains("frozen"));
}

#[tokio::test]
async fn workspace_root_build_skips_unrelated_default_members() {
    let (_checkout, source) = image_source().await;
    let neighbor = source.join("neighbor");
    fs::create_dir_all(neighbor.join("src")).unwrap();
    fs::write(
        neighbor.join("src/lib.rs"),
        r#"compile_error!("unexpected sibling");"#,
    )
    .unwrap();
    fs::write(
        neighbor.join("Cargo.toml"),
        r#"[package]
name = "neighbor"
version = "0.1.0"
edition = "2024"
"#,
    )
    .unwrap();
    fs::write(
        source.join("Cargo.toml"),
        r#"[package]
name = "demo"
version = "0.1.0"
edition = "2024"
[workspace]
members = ["neighbor"]
default-members = [".", "neighbor"]
[lib]
crate-type = ["cdylib"]
[profile.fast]
inherits = "dev"
"#,
    )
    .unwrap();
    fs::write(
        source.join("src/lib.rs"),
        r#"#[unsafe(no_mangle)] pub extern "C" fn demo() {}"#,
    )
    .unwrap();
    let mut manifest = fs::read_to_string(source.join("Vigilo.toml")).unwrap();
    manifest.push_str("\n[profile.fast]\nwasm = \"wasm32-wasip2/fast/demo.wasm\"\n");
    fs::write(source.join("Vigilo.toml"), manifest).unwrap();
    let mut cargo = Command::new(env!("CARGO"));
    cargo.current_dir(&source).env_clear().kill_on_drop(true);
    toolchain(&mut cargo);
    let setup = run(&mut cargo, &["generate-lockfile", "--offline"], 60).await;
    assert!(setup.status.success(), "{setup:?}");
    let mut cmd = command(&source);
    toolchain(&mut cmd);
    let out = run(
        &mut cmd,
        &["-v", "evaluator", "dev", ".", "--profile", "fast"],
        660,
    )
    .await;
    let log = String::from_utf8_lossy(&out.stderr);
    assert!(
        log.contains("local evaluator component ready") && log.contains("vigilo/demo:0.1.0"),
        "{log}"
    );
}

#[tokio::test]
async fn local_output_preserves_abstention_and_rejects_nonfinite_measurements() {
    let (_checkout, source) = image_source().await;
    let path = source.join("src/lib.rs");
    let code = fs::read_to_string(&path).unwrap();
    let outcome = "EvaluatorOutcome::Completed(Measurement::Binary(expected == observed))";
    fs::write(&path,code.replace(outcome,r#"EvaluatorOutcome::Abstained(Abstention {category:"unsupported".into(),reason:None})"#)).unwrap();
    let out = data(&dev(&source, &[], 0).await);
    assert_eq!(out["output"]["outcome"]["kind"], "abstained");
    assert_eq!(out["output"]["outcome"]["value"]["category"], "unsupported");
    fs::write(&path,code.replace(outcome,"EvaluatorOutcome::Completed(Measurement::Numeric(NumericMeasurement {value:f64::NAN,unit:None}))")).unwrap();
    let invalid = dev(&source, &[], 1).await;
    assert!(invalid.stdout.is_empty());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("finite"));
}
