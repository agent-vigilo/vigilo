//! Compare CLI and embedded selection on an empty registry. The source package
//! contributes signed image cases, while a different package scores every edit.
//! Drop the package workspace before discovery so only registry data can supply it.
use tokio_util::sync::CancellationToken;
use vigilo::operations::{
    Client,
    Config,
    PrepareRun,
    datasets::{
        CaseFiles,
        InputFormat,
        PreparedDataset,
        Segmentation,
    },
    evaluators::{
        EvaluatorClient,
        EvaluatorId,
        Options,
        RegistryBinding,
    },
};

use super::*;

const POLICY: &str = "single-default";

struct Files(PathBuf);
impl CaseFiles for Files {
    fn open(&self, path: &str) -> std::io::Result<Box<dyn Read + Send>> {
        assert!(matches!(
            path,
            "local.jsonl" | "source.png" | "clockwise.png"
        ));
        Ok(Box::new(fs::File::open(self.0.join(path))?))
    }
}

fn cli(f: &E2eFixture, args: &[&str]) -> anyhow::Result<Value> {
    Ok(run_vigilo_json(&f.config, PRIMARY_ALIAS, POLICY, args.iter().copied())?["data"].take())
}

async fn discover(
    f: &E2eFixture,
    registry: &EvaluatorClient,
    name: &str,
    groups: &[&str],
    selected: &str,
) -> anyhow::Result<Value> {
    let id = EvaluatorId::parse(name)?;
    let page = registry
        .list_collections(&id, Default::default(), None)
        .await?;
    assert_eq!(
        page.items
            .iter()
            .map(|i| i.name.as_str())
            .collect::<Vec<_>>(),
        groups
    );
    assert!(page.next.is_none());
    assert_eq!(
        cli(f, &["evaluator", name, "collection", "list"])?,
        serde_json::to_value(&page)?
    );
    let cases = registry
        .list_collection_cases(&id, selected, Default::default(), None)
        .await?;
    assert!(cases.next.is_none());
    assert_eq!(cases.release.publication_id, page.release.publication_id);
    let data = cli(
        f,
        &["evaluator", name, "collection", selected, "case", "list"],
    )?;
    assert_eq!(data, serde_json::to_value(cases)?);
    Ok(data)
}

struct Matrix<'a> {
    f: &'a E2eFixture,
    dir: &'a Path,
    profile: Value,
    client: Client,
    registry: EvaluatorClient,
    storage: String,
    scorer: Value,
}

impl Matrix<'_> {
    async fn check(
        &self,
        cases: Value,
        origins: &[Value],
        expected: &[(Uuid, bool)],
    ) -> anyhow::Result<()> {
        // Give both uploads the same explicit identity for byte-for-byte comparison.
        let document = serde_yaml::to_string(&json!({"dataset_id":Uuid::now_v7(),"cases":cases}))?;
        let path = self.dir.join("dataset.yaml");
        fs::write(&path, &document)?;
        let cancel = CancellationToken::new();
        let datasets = self.client.datasets(&self.storage)?;
        let runs = self.client.runs(&self.storage)?;
        let mut baseline: Option<Vec<u8>> = None;
        for embedded in [false, true] {
            let upload = if embedded {
                let prepared = PreparedDataset::prepare_with_sources(
                    document.as_bytes(),
                    InputFormat::Yaml,
                    Segmentation::default(),
                    Some(Arc::new(Files(self.dir.to_owned()))),
                    Some(&self.registry),
                    &cancel,
                )
                .await?;
                datasets
                    .upload(prepared, None, &cancel)
                    .await?
                    .reference
                    .upload_id
            } else {
                Uuid::parse_str(&upload_dataset(self.f, &path)?)?
            };
            let sources = datasets
                .list_sources(upload, Default::default(), &cancel)
                .await?;
            assert!(sources.next.is_none());
            assert_eq!(sources.items.len(), origins.len());
            let rows = cli(
                self.f,
                &[
                    "dataset",
                    &upload.to_string(),
                    "source",
                    "list",
                    "--storage-config",
                    &std::env::var("VIGILO_STORAGE_CONFIG")?,
                ],
            )?;
            assert_eq!(rows, serde_json::to_value(&sources)?);
            for (source, origin) in sources.items.iter().zip(origins) {
                assert_eq!(serde_json::to_value(&source.origin)?, *origin);
            }
            let run = if embedded {
                let id = Uuid::now_v7();
                let submitted = runs
                    .create_run(
                        PrepareRun {
                            run_id: id,
                            dataset_upload_id: upload,
                            profile: self.profile.clone(),
                        },
                        &cancel,
                    )
                    .await?;
                assert_eq!(submitted.data.run_id, id);
                id
            } else {
                let data = cli(
                    self.f,
                    &[
                        "run",
                        "create",
                        "--profile-file",
                        path_arg(&self.dir.join("profile.yaml"))?,
                        "--dataset-upload-id",
                        &upload.to_string(),
                    ],
                )?;
                serde_json::from_value(data["run_id"].clone())?
            };
            let status = drive_run_to_status(
                self.f,
                "signed collections",
                PRIMARY_ALIAS,
                POLICY,
                run,
                "completed",
            )
            .await?;
            let pass = expected.iter().all(|(_, ok)| *ok);
            assert_eq!(
                status["data"]["gate_status"],
                if pass { "pass" } else { "fail" }
            );
            assert_eq!(status["data"]["terminal_execution_count"], expected.len());
            let observed = self.client.run_status(run).await?;
            assert!(observed.terminal);
            assert_eq!(observed.gate_passed, pass);
            let results: Vec<(Uuid, bool, String, String, String)> = sqlx::query_as(
                "SELECT e.case_id,r.raw_boolean,r.evaluator_ref,r.publication_id,g.overall_status::text
                 FROM evaluator_results r
                 JOIN execution_aggregates g USING (run_id,run_shard,execution_id,attempt_id)
                 JOIN executions e ON (e.run_id,e.run_shard,e.id)=(r.run_id,r.run_shard,r.execution_id)
                 WHERE e.run_id=$1 AND r.outcome='completed'"
            )
            .bind(run)
            .fetch_all(&self.f.primary)
            .await?;
            assert_eq!(results.len(), expected.len());
            for &(id, ok) in expected {
                let row = results.iter().find(|r| r.0 == id).expect("selected case");
                assert_eq!(row.1, ok);
                assert_eq!(row.2, image_edit::ID);
                assert_eq!(row.3, self.scorer["publication_id"]);
                assert_eq!(row.4, if ok { "passed" } else { "failed" });
            }
            let bytes = if embedded {
                let mut output = Vec::new();
                datasets.download(upload, &mut output, &cancel).await?;
                output
            } else {
                let output = self.dir.join(format!("{run}.jsonl"));
                run_vigilo_ok(
                    &self.f.config,
                    PRIMARY_ALIAS,
                    POLICY,
                    [
                        "dataset",
                        &upload.to_string(),
                        "download",
                        "--storage-config",
                        &std::env::var("VIGILO_STORAGE_CONFIG")?,
                        "--output-file",
                        path_arg(&output)?,
                    ],
                )?;
                fs::read(output)?
            };
            let records = parse_jsonl(&bytes)?;
            assert_eq!(records.len(), expected.len() + 1);
            for (record, (id, _)) in records[1..].iter().zip(expected) {
                assert_eq!(record["id"], id.to_string());
            }
            if let Some(first) = &baseline {
                assert_eq!(parse_jsonl(first)?, records);
                assert!(bytes == *first, "dataset encoding differs between clients");
            } else {
                baseline = Some(bytes);
            }
        }
        Ok(())
    }
}

fn origin(data: &Value, collection: &str) -> Value {
    let r = &data["release"];
    json!({
        "evaluator":r["evaluator"],
        "collection":collection,
        "publication_id":r["publication_id"],
        "archive_blake3":r["archive_blake3"]
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_selection_through_cli_and_operations() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::unseeded(false).await? else {
        return Ok(());
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let example = root.join("example/image-edit");
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_package_releases")
        .fetch_one(&f.primary)
        .await?;
    assert_eq!(count, 0);
    let source = tempfile::tempdir()?;
    let assets = source.path().join("evaluators/sentiment-basic-en");
    fs::create_dir_all(&assets)?;
    for name in ["source.png", "clockwise.png"] {
        fs::copy(example.join(name), dir.join(name))?;
        fs::copy(example.join(name), assets.join(name))?;
    }
    let local = Uuid::now_v7();
    let selected = Uuid::now_v7();
    let mismatch = Uuid::now_v7();
    let excluded = Uuid::now_v7();
    let document: Value = serde_yaml::from_slice(&fs::read(example.join("dataset.yaml"))?)?;
    let case = |id: Uuid| {
        let mut v = document["cases"][0].clone();
        v["id"] = json!(id);
        v
    };
    fs::write(dir.join("local.jsonl"), format!("{}\n", case(local)))?;
    let owner = fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)?;
    let client = Client::new(Config::new(f.config.primary_url.clone()))?
        .with_evaluator_registry(RegistryBinding::new(&owner)?);
    let storage = fs::read_to_string(std::env::var("VIGILO_STORAGE_CONFIG")?)?;
    let datasets = client.datasets(&storage)?;
    let local_only = json!({"files":["local.jsonl"]});
    let path = dir.join("original.yaml");
    fs::write(&path, serde_yaml::to_string(&json!({"cases":local_only}))?)?;
    let original = Uuid::parse_str(&upload_dataset(&f, &path)?)?;
    let cancel = CancellationToken::new();
    let mut before = Vec::new();
    datasets.download(original, &mut before, &cancel).await?;
    Box::pin(image_edit::install(&f, root, dir)).await?;
    let mut wrong = case(mismatch);
    wrong["assets"]["expected"]["reference"]["path"] = json!("source.png");
    let signer = publisher_fixture::Signer::register(&f.primary, "fixture").await?;
    let name = bundled::publish_in(
        &f,
        &signer,
        "1.0.0",
        &[&[case(selected), wrong], &[case(excluded)]],
        &[],
        source.path(),
    )
    .await?;
    source.close()?;
    let registry = client.evaluators("fixture", Options::default())?;
    let suite = discover(&f, &registry, &name, &["baseline", "group1"], "baseline").await?;
    assert_eq!(suite["items"][0]["id"], selected.to_string());
    assert_eq!(suite["items"][1]["id"], mismatch.to_string());
    let image = discover(
        &f,
        &registry,
        image_edit::ID,
        &["rotation", "reflection", "cropping", "identity"],
        "identity",
    )
    .await?;
    let identity = serde_json::from_value(image["items"][0]["id"].clone())?;
    let (mut editor, port) = image_edit::start_editor(&example).await?;
    let mut profile: Value = serde_yaml::from_slice(&fs::read(example.join("profile.yaml"))?)?;
    profile["harness"]["http"]["url"] = json!(format!("http://127.0.0.1:{port}/edit"));
    fs::write(dir.join("profile.yaml"), serde_yaml::to_string(&profile)?)?;
    let matrix = Matrix {
        f: &f,
        dir,
        profile,
        client,
        registry,
        storage,
        scorer: image["release"].clone(),
    };
    let pick = json!({"evaluator":name,"collections":["baseline"]});
    let first = origin(&suite, "baseline");
    Box::pin(matrix.check(
        json!({"bundled":[pick]}),
        std::slice::from_ref(&first),
        &[(selected, true), (mismatch, false)],
    ))
    .await?;
    let mixed = json!({
        "files":["local.jsonl"],
        "bundled":[pick,{"evaluator":image_edit::ID,"collections":["identity"]}]
    });
    Box::pin(matrix.check(
        mixed,
        &[Value::Null, first, origin(&image, "identity")],
        &[
            (local, true),
            (selected, true),
            (mismatch, false),
            (identity, true),
        ],
    ))
    .await?;
    Box::pin(matrix.check(local_only, &[Value::Null], &[(local, true)])).await?;
    let mut after = Vec::new();
    datasets.download(original, &mut after, &cancel).await?;
    assert_eq!(before, after);
    let records = parse_jsonl(&after)?;
    assert_eq!(records.len(), 2);
    assert_eq!(records[1]["id"], local.to_string());
    editor.kill().await?;
    Ok(())
}
