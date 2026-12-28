//! Local fixture ingestion and raw outcome assertions. One bounded row is
//! paired with one resolved case. Path reads use the evaluator directory
//! capability and never grant the guest access to the filesystem.

use std::{
    io::{
        BufRead,
        BufReader,
        Read,
    },
    path::Path,
    sync::Arc,
};

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::{
    Value,
    json,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    contracts::{
        case_storage::{
            assets::Binding,
            strict_json,
            validate_source_path,
        },
        evaluator::{
            AgentOutput,
            Asset,
            AssetDescriptor,
            EvaluatorInput,
            EvaluatorOutcome,
            Measurement,
            TestCase,
            test_input::{
                self,
                LocalBytes,
                MAX_RESPONSE_BYTES,
            },
        },
        run::DatasetCase,
    },
    dataset_ingestion::{
        PreparedAssets,
        sources::{
            Opener,
            Root,
        },
    },
    evaluator_package,
    operations::evaluators::local::LocalEvaluator,
};

const ROW_LIMIT: u64 = 32 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    case_id: Uuid,
    actual: AgentOutput,
    response: Option<Response>,
    #[serde(default = "empty_config")]
    evaluator_config: Value,
    expect: Assertion,
}

fn empty_config() -> Value {
    json!({})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    path: Option<String>,
    body: Option<String>,
    base64: Option<String>,
    content_type: Option<String>,
    configuration: Option<crate::response::ResponseConfiguration>,
}

impl Response {
    fn attach(self, opener: &mut Opener, actual: &mut AgentOutput) -> Result<()> {
        let bytes = match (self.path, self.body, self.base64) {
            (Some(path), None, None) => {
                validate_source_path(&path)?;
                let reader = opener.read(&format!("dev/{path}"), false)?;
                evaluator_package::read_bounded(reader, MAX_RESPONSE_BYTES as u64)?
            }
            (None, body, base64) => test_input::response_bytes(body, base64)?,
            _ => bail!("response requires exactly one source"),
        };
        test_input::attach_response(
            actual,
            bytes,
            self.content_type,
            self.configuration.as_ref(),
        )
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Assertion {
    Completed(Measurement),
    Abstained { category: String },
}

impl From<EvaluatorOutcome> for Assertion {
    fn from(outcome: EvaluatorOutcome) -> Self {
        match outcome {
            EvaluatorOutcome::Completed(m) => Self::Completed(m),
            EvaluatorOutcome::Abstained(a) => Self::Abstained {
                category: a.category,
            },
        }
    }
}

type Rows = BufReader<Box<dyn Read + Send>>;

/// Collection records require named fields even where the shared sample decoder
/// accepts extensions or positional sequences. Leave user JSON values opaque.
fn validate_actual(value: &Value) -> Result<()> {
    let actual = value.as_object().context("expected actual object")?;
    ensure!(
        actual.keys().all(|k| matches!(
            k.as_str(),
            "text" | "structured" | "tool_calls" | "trace" | "raw" | "metadata"
        )),
        "unknown actual field"
    );
    for (field, allowed) in [
        ("tool_calls", ["name", "arguments", "result"]),
        ("trace", ["kind", "name", "payload"]),
    ] {
        let Some(entries) = actual.get(field) else {
            continue;
        };
        let entries = entries
            .as_array()
            .with_context(|| format!("expected actual.{field} array"))?;
        for entry in entries {
            let record = entry
                .as_object()
                .with_context(|| format!("expected actual.{field} object"))?;
            ensure!(
                record.keys().all(|key| allowed.contains(&key.as_str())),
                "unknown actual.{field} field"
            );
        }
    }
    Ok(())
}

fn row(reader: &mut Rows) -> Result<Fixture> {
    let mut bytes = Vec::new();
    reader.take(ROW_LIMIT + 1).read_until(b'\n', &mut bytes)?;
    ensure!(
        !bytes.is_empty() && bytes.len() as u64 <= ROW_LIMIT,
        "missing or oversized fixture"
    );
    let value = strict_json(&bytes)?;
    validate_actual(&value["actual"])?;
    let expected = &value["expect"]["value"];
    if value["expect"]["kind"] == "completed" {
        let fields = expected.as_object().context("expected a measurement")?;
        ensure!(
            fields.keys().all(|k| k == "value"
                || k == "kind"
                || (k == "unit" && expected["kind"] == "numeric")),
            "unknown measurement field"
        );
    }
    Ok(serde_json::from_value(value)?)
}

pub(super) struct Runner<'a> {
    evaluator: &'a LocalEvaluator,
    opener: Opener,
    rows: Option<Rows>,
    location: Value,
    line: usize,
    passed: usize,
}

impl<'a> Runner<'a> {
    pub fn new(root: &Path, evaluator: &'a LocalEvaluator) -> Result<Self> {
        Ok(Self {
            evaluator,
            opener: Opener::new(Root::Manifest, &root.join(evaluator_package::MANIFEST))?,
            rows: None,
            location: json!({"category":"source"}),
            line: 0,
            passed: 0,
        })
    }

    pub fn begin(&mut self, name: &str) -> Result<()> {
        let path = format!("dev/{name}.jsonl");
        validate_source_path(&path)?;
        self.location = json!({"category":"fixture","collection":name,"fixture":path,"line":1});
        self.rows = Some(BufReader::new(self.opener.open(&path)?));
        self.line = 0;
        Ok(())
    }

    pub fn source(&mut self, file: &str, line: usize) {
        self.location["category"] = json!("source");
        self.location["file"] = json!(file);
        self.location["source_line"] = json!(line);
        self.location["line"] = json!(self.line + 1);
        self.location["case_id"] = Value::Null;
    }

    pub fn end(&mut self) -> Result<()> {
        let mut rows = self.rows.take().context("missing fixture reader")?;
        self.location["case_id"] = Value::Null;
        self.location["category"] = json!("extra_fixture");
        self.location["line"] = json!(self.line + 1);
        ensure!(rows.fill_buf()?.is_empty(), "extra fixture");
        self.location = json!({"category":"source"});
        Ok(())
    }

    pub async fn run(
        &mut self,
        case: DatasetCase,
        paths: Value,
        bindings: Vec<Binding>,
        assets: &PreparedAssets,
    ) -> Result<()> {
        self.line += 1;
        self.location["line"] = json!(self.line);
        self.location["case_id"] = json!(case.id);
        self.location["category"] = json!("fixture");
        let mut fixture = row(self.rows.as_mut().context("missing fixture reader")?)?;
        ensure!(fixture.case_id == case.id, "fixture case ID mismatch");
        if let Some(response) = fixture.response {
            response.attach(&mut self.opener, &mut fixture.actual)?;
        }
        self.location["category"] = json!("asset");
        let mut grants = Vec::new();
        let cancel = CancellationToken::new();
        for required in self.evaluator.requirements().await? {
            let binding = bindings
                .iter()
                .find(|b| {
                    b.role == required.role.as_str()
                        && b.name == required.name
                        && required.accepts(&b.media_type)
                })
                .context("missing or incompatible case asset")?;
            let path = paths[&binding.role][&binding.name]["path"]
                .as_str()
                .context("missing asset path")?;
            let data = assets.read_verified(path, &binding.file, &cancel).await?;
            grants.push(Asset {
                descriptor: AssetDescriptor {
                    role: required.role,
                    name: binding.name.clone(),
                    media_type: binding.media_type.clone(),
                },
                length: binding.file.byte_length,
                reader: Arc::new(LocalBytes(data)),
            });
        }
        let id = case.id.to_string();
        let input = EvaluatorInput {
            run_id: "local".into(),
            execution_id: id.clone(),
            attempt_id: format!("{id}-1"),
            case: TestCase {
                id,
                task_type: case.task_type,
                case_group: case.case_group,
                input: case.input,
                expected: case.expected,
                context: case.context,
                tags: case.tags,
                metadata: case.metadata,
            },
            actual: fixture.actual,
            evaluator_config: fixture.evaluator_config,
            case_assets: grants,
            http_policy: None,
            http_invocation: None,
        };
        self.location["category"] = json!("evaluation");
        let observed = Assertion::from(self.evaluator.evaluate_case(input).await?.outcome);
        if observed != fixture.expect {
            self.location["category"] = json!("mismatch");
            self.location["expected"] = bounded_assertion(&fixture.expect);
            self.location["observed"] = bounded_assertion(&observed);
            bail!("collection assertion failed");
        }
        self.passed += 1;
        Ok(())
    }

    pub fn summary(self, complete: bool) -> Value {
        json!({
            "passed": self.passed,
            "failed": usize::from(!complete),
            "complete": complete,
            "failure": (!complete).then_some(self.location)
        })
    }
}

fn bounded_assertion(value: &Assertion) -> Value {
    if serde_json::to_vec(value).is_ok_and(|b| b.len() <= 4096) {
        json!(value)
    } else {
        json!({"omitted":true})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(expect: Value) -> Result<Assertion> {
        let input = json!({"case_id":Uuid::nil(),"actual":{},"expect":expect});
        let reader = std::io::Cursor::new(serde_json::to_vec(&input)?);
        Ok(row(&mut Rows::new(Box::new(reader)))?.expect)
    }

    fn fixture(actual: Value) -> Result<Fixture> {
        let input = json!({"case_id":Uuid::nil(),"actual":actual,
            "expect":{"kind":"completed","value":{"kind":"binary","value":true}}});
        let reader = std::io::Cursor::new(serde_json::to_vec(&input)?);
        row(&mut Rows::new(Box::new(reader)))
    }

    #[test]
    fn nested_fixture_rejects_unknown_tool_call_fields() {
        let actual = json!({"tool_calls":[{"name":"first","arguments":{}},
            {"name":"second","arguments":{},"reslut":"ignored"}]});
        assert!(fixture(actual).is_err(), "accepted misspelled tool result");
    }

    #[test]
    fn nested_fixture_rejects_unknown_trace_fields() {
        let actual = json!({"trace":[{"kind":"state"},{"kind":"message","paylod":"ignored"}]});
        assert!(
            fixture(actual).is_err(),
            "accepted misspelled trace payload"
        );
    }

    #[test]
    fn nested_fixture_requires_named_record_fields() {
        for actual in [
            json!({"tool_calls":[["tool",{},null]]}),
            json!({"trace":[["message",null,{}]]}),
            json!({"tool_calls":[{"name":"missing arguments"}]}),
            json!({"trace":[{"payload":{}}]}),
            json!({"trace":null}),
            json!({"tool_calls":{}}),
        ] {
            assert!(fixture(actual.clone()).is_err(), "accepted {actual}");
        }
    }

    #[test]
    fn nested_fixture_preserves_opaque_json_and_optional_defaults() -> Result<()> {
        let opaque = json!({"reslut":[{"paylod":true}],"trace":[null],"tool_calls":"free text"});
        let actual = json!({"text":"hello","structured":opaque,"metadata":opaque,"raw":opaque,
            "tool_calls":[{"name":"one","arguments":opaque,"result":opaque},{"name":"two","arguments":[1,null]}],
            "trace":[{"kind":"message","name":"note","payload":opaque},{"kind":"state"}]});
        let parsed = fixture(actual.clone())?.actual;
        let mut expected = actual;
        expected["tool_calls"][1]["result"] = Value::Null;
        expected["trace"][1]["name"] = Value::Null;
        expected["trace"][1]["payload"] = json!({});
        assert_eq!(serde_json::to_value(parsed)?, expected);
        Ok(())
    }

    #[test]
    fn assertions_match_raw_measurement_and_abstention_category() -> Result<()> {
        let numeric = |value: f64, unit: &str| json!({"kind":"completed","value":{"kind":"numeric","value":value,"unit":unit}});
        let expected = parse(numeric(1.0, "seconds"))?;
        assert_ne!(expected, parse(numeric(1.0, "ms"))?);
        assert_ne!(expected, parse(numeric(1.0 + f64::EPSILON, "seconds"))?);
        let ordinal =
            |value: &str| json!({"kind":"completed","value":{"kind":"ordinal","value":value}});
        assert_ne!(parse(ordinal("yes"))?, parse(ordinal("YES"))?);
        assert_eq!(
            parse(json!({"kind":"abstained","value":{"category":"unsupported"}}))?,
            Assertion::from(EvaluatorOutcome::Abstained(
                crate::contracts::evaluator::Abstention {
                    category: "unsupported".into(),
                    reason: Some("private reason".into())
                }
            ))
        );
        assert!(
            parse(
                json!({"kind":"abstained","value":{"category":"unsupported","reason":"ignored"}})
            )
            .is_err()
        );
        assert!(
            parse(
                json!({"kind":"completed","value":{"kind":"binary","value":false,"unit":"invalid"}})
            )
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn grants_reject_changed_bytes_after_case_resolution() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("file.bin");
        std::fs::write(&path, b"first")?;
        let source = json!({"assets":{"context":{"data":{"path":"file.bin","media_type":"application/octet-stream"}}}});
        let mut assets = PreparedAssets::default();
        let token = CancellationToken::new();
        let bindings = assets.resolve(
            &source,
            &Root::Manifest,
            &dir.path().join("Vigilo.toml"),
            Default::default(),
            &token,
        )?;
        let bytes = assets
            .read_verified("file.bin", &bindings[0].file, &token)
            .await?;
        std::fs::write(path, b"other")?;
        assert_eq!(bytes, b"first");
        assert!(
            assets
                .read_verified("file.bin", &bindings[0].file, &token)
                .await
                .is_err()
        );
        Ok(())
    }
}
