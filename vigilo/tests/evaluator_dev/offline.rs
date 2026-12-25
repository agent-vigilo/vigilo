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
        for name in ["DATABASE_URL", "VIGILO_SYSTEM_CONFIG", "VIGILO_EVALUATOR_HTTP_CONFIG"] {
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
    let mut escape = row.clone();
    escape["response"]["path"] = json!("../cases/source.png");
    let mut wrong = row.clone();
    wrong["case_id"] = json!(GENERATED);
    let mut extra = row.clone();
    extra["unexpected"] = json!(1);
    for invalid in [
        String::new(),
        format!("{row}\n{row}\n"),
        escape.to_string(),
        wrong.to_string(),
        extra.to_string(),
    ] {
        fs::write(&fixture, invalid).unwrap();
        dev(&source, &flags, 1).await;
    }
}
