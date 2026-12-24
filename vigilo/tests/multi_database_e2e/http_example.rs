//! Run the public HTTP quickstart against its actual standard-library endpoint.
//! Bind an ephemeral loopback port and keep the child scoped to this fixture.

use tokio::io::{
    AsyncBufReadExt,
    BufReader,
};

use super::*;

#[tokio::test]
async fn echo_quickstart_keeps_evidence_with_its_original_case() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../example");
    let mut server = tokio::process::Command::new("python3")
        .current_dir(root.join("http"))
        .args([
            "-B",
            "-c",
            "from echo import HTTPServer, Echo
server = HTTPServer(('127.0.0.1', 0), Echo)
print(server.server_port, flush=True)
server.serve_forever()",
        ])
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .spawn()?;
    let mut port = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        BufReader::new(server.stdout.take().unwrap()).read_line(&mut port),
    )
    .await??;
    let port: u16 = port.trim().parse()?;
    let source = fs::read_to_string(root.join("http/profile.yaml"))?;
    assert!(source.contains("http://agent:8080/echo"));
    let dir = tempfile::tempdir()?;
    let profile = dir.path().join("profile.yaml");
    fs::write(
        &profile,
        source.replace("agent:8080", &format!("127.0.0.1:{port}")),
    )?;
    let dataset = root.join("dataset.yaml");
    let run_command = |command| {
        run_vigilo_json(
            &fixture.config,
            PRIMARY_ALIAS,
            "single-default",
            [
                "run",
                command,
                "--profile-file",
                path_arg(&profile)?,
                "--dataset-file",
                path_arg(&dataset)?,
            ],
        )
    };
    assert_eq!(run_command("validate")?["data"]["valid"], true);
    let run: Uuid = run_command("create")?["data"]["run_id"]
        .as_str()
        .unwrap()
        .parse()?;
    drive_run_to_status(
        &fixture,
        "echo quickstart",
        PRIMARY_ALIAS,
        "single-default",
        run,
        "completed",
    )
    .await?;
    server.kill().await?;
    let results = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "single-default",
        ["run", &run.to_string(), "results"],
    )?;
    assert_eq!(results["data"]["results"]["status_counts"]["passed"], 2);

    let data: Value = serde_yaml::from_str(&fs::read_to_string(dataset)?)?;
    let attempts: Vec<(Uuid, Value)> = sqlx::query_as(
        "SELECT e.case_id,a.response_evidence FROM executions e JOIN execution_attempts a
         ON (a.run_id,a.run_shard,a.execution_id)=(e.run_id,e.run_shard,e.id) WHERE e.run_id=$1",
    )
    .bind(run)
    .fetch_all(&fixture.primary)
    .await?;
    assert_eq!(attempts.len(), 2);
    for case in data["cases"].as_array().unwrap() {
        let id: Uuid = case["id"].as_str().unwrap().parse()?;
        let evidence = &attempts.iter().find(|row| row.0 == id).unwrap().1;
        let bytes = retained_bytes(evidence).await?;
        let text = case["input"]["user_message"].as_str().unwrap();
        let raw = bytes.strip_suffix(text.as_bytes()).expect("mapped message");
        assert_eq!(serde_json::from_slice::<Value>(raw)?, json!({"text":text}));
    }
    Ok(())
}
