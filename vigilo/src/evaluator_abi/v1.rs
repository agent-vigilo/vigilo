//! Adapter for `vigilo:evaluator@1.0.0`.

use std::sync::LazyLock;

use serde_json::Value;
use wasmtime::component;

use super::{
    EvaluatorAbiAdapter,
    ScoringInvocation,
};
use crate::{
    context::wasm::{
        EvaluatorHost,
        Wasm,
    },
    contracts::{
        evaluator::{
            Abstention,
            DiagnosticFinding,
            EvaluatorIdentity,
            EvaluatorInput,
            EvaluatorOutcome,
            EvaluatorOutput,
            EvaluatorReportedError,
            Measurement,
            Severity,
        },
        evaluator_abi::EvaluatorAbiIdentity,
    },
};

#[path = "v1/evidence.rs"]
mod evidence;

#[cfg(all(test, feature = "evaluator-abi-fixtures"))]
#[path = "v1/pressure.rs"]
pub(super) mod pressure;

const WIT: &[u8] = include_bytes!("../../wit/evaluator/v1.0.0/evaluator.wit");

mod bindings {
    wasmtime::component::bindgen!({
        path: "wit/evaluator/v1.0.0/evaluator.wit",
        world: "evaluator-world",
    });
}

pub(super) struct V1Adapter;

pub(super) static ADAPTER: V1Adapter = V1Adapter;

static IDENTITY: LazyLock<EvaluatorAbiIdentity> = LazyLock::new(|| EvaluatorAbiIdentity {
    package: "vigilo:evaluator".to_string(),
    world: "evaluator-world".to_string(),
    interface: "evaluator".to_string(),
    version: "1.0.0".to_string(),
    contract_hash: blake3::hash(WIT).to_hex().to_string(),
    adapter: "vigilo-evaluator-v1@1".to_string(),
});

impl EvaluatorAbiAdapter for V1Adapter {
    fn identity(&self) -> &'static EvaluatorAbiIdentity {
        &IDENTITY
    }

    #[cfg(test)]
    fn fixture_artifact(&self) -> &'static str {
        "sentiment_basic_en.wasm"
    }

    fn prepare(
        &self,
        runtime: &Wasm,
        component: &component::Component,
    ) -> anyhow::Result<component::InstancePre<EvaluatorHost>> {
        let mut linker = component::Linker::new(runtime.engine());
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker)?;
        bindings::vigilo::evaluator::executor::add_to_linker::<
            _,
            wasmtime::component::HasSelf<EvaluatorHost>,
        >(&mut linker, |host: &mut EvaluatorHost| host)?;
        let instance_pre = linker.instantiate_pre(component)?;
        // Import linking alone accepts components with missing exports. Check
        // the generated world types before publication without executing Wasm.
        bindings::EvaluatorWorldPre::new(instance_pre.clone())?;
        Ok(instance_pre)
    }

    fn asset_requirements(
        &self,
        runtime: &Wasm,
        instance_pre: &component::InstancePre<EvaluatorHost>,
    ) -> anyhow::Result<Vec<vigilo::response::AssetRequirement>> {
        let mut store = runtime.evaluator_store()?;
        let instance = instance_pre.instantiate(&mut store)?;
        let bindings = bindings::EvaluatorWorld::new(&mut store, &instance)?;
        let requirements = bindings
            .vigilo_evaluator_evaluator()
            .call_requirements(&mut store)?;
        evidence::asset_requirements(&requirements)
    }

    fn execute(
        &self,
        runtime: &Wasm,
        instance_pre: &component::InstancePre<EvaluatorHost>,
        input: EvaluatorInput,
    ) -> anyhow::Result<ScoringInvocation> {
        let mut store = runtime.evaluator_store()?;
        let instance = instance_pre.instantiate(&mut store)?;
        let bindings = bindings::EvaluatorWorld::new(&mut store, &instance)?;
        let requirements = bindings
            .vigilo_evaluator_evaluator()
            .call_requirements(&mut store)?;
        evidence::validate(&requirements, &input.actual)?;
        let response_evidence = evidence::bind(store.data_mut(), &input.actual)?;
        let assets = evidence::bind_assets(store.data_mut(), &requirements, &input.case_assets)?;
        store.data_mut().http_policy = input.http_policy.clone();
        store.data_mut().http_invocation = input.http_invocation.clone();
        let mut input = map_input(input)?;
        input.test_case.assets = assets;
        input.response_evidence = response_evidence;
        let output = bindings
            .vigilo_evaluator_evaluator()
            .call_evaluate(&mut store, &input)
            .map_err(|err| anyhow::anyhow!("evaluator trapped in wasm sandbox: {}", err))
            .and_then(|result| {
                result.map_err(|err| {
                    anyhow::Error::new(EvaluatorReportedError {
                        code: if err.code.trim().is_empty() {
                            "invalid_evaluator_error".to_string()
                        } else {
                            err.code
                        },
                        message: err.message,
                    })
                })
            })
            .and_then(map_output);
        Ok(ScoringInvocation {
            runtime_version: runtime.runtime_version(),
            output,
        })
    }
}

impl bindings::vigilo::evaluator::executor::Host for EvaluatorHost {
    fn read_resource(
        &mut self,
        handle: u64,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Vec<u8>, bindings::vigilo::evaluator::types::ResourceReadError> {
        self.read_evaluator_resource(handle, offset, max_bytes)
            .map_err(|error| {
                use bindings::vigilo::evaluator::types::ResourceReadError as WitError;
                use vigilo::response::ResourceReadError as HostError;
                match error {
                    HostError::Unavailable => WitError::Unavailable,
                    HostError::InvalidHandle => WitError::InvalidHandle,
                    HostError::OutOfBounds => WitError::OutOfBounds,
                    HostError::LimitExceeded => WitError::LimitExceeded,
                }
            })
    }

    fn trace(&mut self, msg: String) {
        if let Some(msg) = self.capped_log_message(msg) {
            tracing::debug!("evaluator.trace: {}", msg);
        }
    }

    fn debug(&mut self, msg: String) {
        if let Some(msg) = self.capped_log_message(msg) {
            tracing::debug!("evaluator.debug: {}", msg);
        }
    }

    fn warn(&mut self, msg: String) {
        if let Some(msg) = self.capped_log_message(msg) {
            tracing::warn!("evaluator.warn: {}", msg);
        }
    }

    fn error(&mut self, msg: String) {
        if let Some(msg) = self.capped_log_message(msg) {
            tracing::warn!("evaluator.error: {}", msg);
        }
    }

    fn send_http_request(
        &mut self,
        req: bindings::vigilo::evaluator::executor::HttpRequest,
    ) -> Result<bindings::vigilo::evaluator::executor::HttpResponse, String> {
        let policy = self
            .http_policy
            .as_ref()
            .ok_or("evaluator HTTP policy unavailable")?;
        let _destination = policy
            .authorize(policy.evaluator_id(), &req.method, &req.uri)
            .map_err(|error| error.to_string())?;
        let invocation = self
            .http_invocation
            .as_ref()
            .ok_or("evaluator HTTP invocation unavailable")?;
        let requested_timeout = req
            .timeout_ms
            .map(|ms| std::time::Duration::from_millis(ms.into()));
        let timeout = match self.http_deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    return Err("evaluator execution deadline exceeded".into());
                }
                Some(requested_timeout.unwrap_or(remaining).min(remaining))
            }
            None => requested_timeout,
        };
        let response = invocation.send(vigilo::evaluator_http::transport::Request {
            method: req.method,
            uri: req.uri,
            headers: req.headers.into_iter().map(|h| (h.name, h.value)).collect(),
            body: req.body.unwrap_or_default(),
            timeout,
        })?;
        Ok(bindings::vigilo::evaluator::executor::HttpResponse {
            status: response.status,
            headers: response
                .headers
                .into_iter()
                .map(
                    |(name, value)| bindings::vigilo::evaluator::executor::HttpHeader {
                        name,
                        value,
                    },
                )
                .collect(),
            body: response.body,
        })
    }
}

fn parse_json(field_name: &str, raw: &str) -> anyhow::Result<Value> {
    if raw.trim().is_empty() {
        return Ok(Value::Object(Default::default()));
    }
    serde_json::from_str(raw).map_err(|err| anyhow::anyhow!("invalid {} JSON: {}", field_name, err))
}

fn serialize_json(field_name: &str, value: &Value) -> anyhow::Result<String> {
    serde_json::to_string(value)
        .map_err(|err| anyhow::anyhow!("invalid {} JSON value: {}", field_name, err))
}

fn serialize_optional_json(
    field_name: &str,
    value: &Option<Value>,
) -> anyhow::Result<Option<String>> {
    value
        .as_ref()
        .map(|value| serialize_json(field_name, value))
        .transpose()
}

fn map_input(input: EvaluatorInput) -> anyhow::Result<bindings::vigilo::evaluator::types::Input> {
    let tool_calls = input
        .actual
        .tool_calls
        .into_iter()
        .map(|call| {
            Ok(bindings::vigilo::evaluator::types::ToolCall {
                name: call.name,
                arguments_json: serialize_json("tool-call.arguments", &call.arguments)?,
                result_json: serialize_optional_json("tool-call.result", &call.result)?,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let trace = input
        .actual
        .trace
        .into_iter()
        .map(|event| {
            Ok(bindings::vigilo::evaluator::types::AgentTraceEvent {
                kind: event.kind,
                name: event.name,
                payload_json: serialize_json("trace.payload", &event.payload)?,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    Ok(bindings::vigilo::evaluator::types::Input {
        run_id: input.run_id,
        execution_id: input.execution_id,
        attempt_id: input.attempt_id,
        test_case: bindings::vigilo::evaluator::types::TestCase {
            assets: vec![],
            id: input.case.id,
            task_type: input.case.task_type,
            case_group: input.case.case_group,
            input_json: serialize_json("case.input", &input.case.input)?,
            expected_json: serialize_optional_json("case.expected", &input.case.expected)?,
            context_json: serialize_optional_json("case.context", &input.case.context)?,
            tags: input.case.tags,
            metadata_json: serialize_json(
                "case.metadata",
                &serde_json::to_value(input.case.metadata)?,
            )?,
        },
        actual: bindings::vigilo::evaluator::types::AgentOutput {
            text: input.actual.text,
            structured_json: serialize_optional_json(
                "actual.structured",
                &input.actual.structured,
            )?,
            tool_calls,
            trace,
            raw_json: serialize_json("actual.raw", &input.actual.raw)?,
            metadata_json: serialize_json("actual.metadata", &input.actual.metadata)?,
        },
        response_evidence: None,
        evaluator_config_json: serialize_json("evaluator_config", &input.evaluator_config)?,
    })
}

fn map_severity(severity: bindings::vigilo::evaluator::types::Severity) -> Severity {
    use bindings::vigilo::evaluator::types::Severity as WitSeverity;
    match severity {
        WitSeverity::None => Severity::None,
        WitSeverity::Low => Severity::Low,
        WitSeverity::Medium => Severity::Medium,
        WitSeverity::High => Severity::High,
        WitSeverity::Critical => Severity::Critical,
    }
}

fn map_measurement(measurement: bindings::vigilo::evaluator::types::Measurement) -> Measurement {
    use bindings::vigilo::evaluator::types::Measurement as WitMeasurement;
    match measurement {
        WitMeasurement::Binary(value) => Measurement::Binary { value },
        WitMeasurement::Numeric(numeric) => Measurement::Numeric {
            value: numeric.value,
            unit: numeric.unit,
        },
        WitMeasurement::Ordinal(value) => Measurement::Ordinal { value },
    }
}

fn map_output(
    output: bindings::vigilo::evaluator::types::Output,
) -> anyhow::Result<EvaluatorOutput> {
    use bindings::vigilo::evaluator::types::EvaluatorOutcome as WitOutcome;

    let outcome = match output.outcome {
        WitOutcome::Completed(measurement) => {
            EvaluatorOutcome::Completed(map_measurement(measurement))
        }
        WitOutcome::Abstained(abstention) => {
            if abstention.category.trim().is_empty() {
                anyhow::bail!("abstention category must not be empty");
            }
            EvaluatorOutcome::Abstained(Abstention {
                category: abstention.category,
                reason: abstention.reason,
            })
        }
    };
    let diagnostics = output
        .diagnostics
        .into_iter()
        .map(|finding| {
            if finding.category.trim().is_empty() {
                anyhow::bail!("diagnostic category must not be empty");
            }
            Ok(DiagnosticFinding {
                severity: map_severity(finding.severity),
                category: finding.category,
                reason: finding.reason,
                evidence: parse_json("evidence-json", &finding.evidence_json)?,
                tags: finding.tags,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    Ok(EvaluatorOutput {
        evaluator: EvaluatorIdentity {
            namespace: output.evaluator.namespace,
            name: output.evaluator.name,
            version: output.evaluator.version,
            content_hash: output.evaluator.content_hash,
            interface_version: output.evaluator.interface_version,
        },
        outcome,
        diagnostics,
        metadata: parse_json("metadata-json", &output.metadata_json)?,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::*;
    use crate::contracts::evaluator::{
        AgentOutput,
        AgentTraceEvent,
        TestCase,
        ToolCall,
    };

    fn evaluator_input() -> EvaluatorInput {
        EvaluatorInput {
            case_assets: vec![],
            http_policy: None,
            http_invocation: None,
            run_id: "run-1".to_string(),
            execution_id: "execution-1".to_string(),
            attempt_id: "attempt-1".to_string(),
            case: TestCase {
                id: "case-1".to_string(),
                task_type: "classification".to_string(),
                case_group: Some("sentiment".to_string()),
                input: json!({"text": "hello"}),
                expected: Some(json!({"label": "positive"})),
                context: None,
                tags: vec!["example".to_string()],
                metadata: BTreeMap::from([("source".to_string(), json!("test"))]),
            },
            actual: AgentOutput {
                streamed_body: None,
                captured_body: None,
                mapping: None,
                text: Some("positive".to_string()),
                structured: Some(json!({"label": "positive"})),
                tool_calls: vec![ToolCall {
                    name: "lookup".to_string(),
                    arguments: json!({"id": 1}),
                    result: Some(json!({"found": true})),
                }],
                trace: vec![AgentTraceEvent {
                    kind: "tool_call".to_string(),
                    name: Some("lookup".to_string()),
                    payload: json!({"step": 1}),
                }],
                raw: json!({"provider": "test"}),
                metadata: json!({"latency_ms": 12}),
            },
            evaluator_config: json!({"threshold": 0.8}),
        }
    }

    #[test]
    fn input_mapping_preserves_structured_fields() {
        let mapped = map_input(evaluator_input()).unwrap();
        assert_eq!(mapped.run_id, "run-1");
        assert_eq!(mapped.test_case.case_group.as_deref(), Some("sentiment"));
        assert_eq!(
            parse_json("input", &mapped.test_case.input_json).unwrap(),
            json!({"text": "hello"})
        );
        assert_eq!(mapped.actual.tool_calls[0].name, "lookup");
        assert_eq!(mapped.actual.trace[0].kind, "tool_call");
    }

    #[test]
    fn output_mapping_rejects_invalid_diagnostics() {
        let mut output = wit_output();
        output.diagnostics[0].category = " ".to_string();
        assert!(
            map_output(output)
                .unwrap_err()
                .to_string()
                .contains("category")
        );

        let mut output = wit_output();
        output.metadata_json = "{".to_string();
        assert!(
            map_output(output)
                .unwrap_err()
                .to_string()
                .contains("metadata-json")
        );

        let mut output = wit_output();
        output.diagnostics[0].evidence_json = "{".to_string();
        assert!(
            map_output(output)
                .unwrap_err()
                .to_string()
                .contains("evidence-json")
        );
    }

    fn wit_output() -> bindings::vigilo::evaluator::types::Output {
        bindings::vigilo::evaluator::types::Output {
            evaluator: bindings::vigilo::evaluator::types::EvaluatorIdentity {
                namespace: "vigilo".to_string(),
                name: "example".to_string(),
                version: "1.0.0".to_string(),
                content_hash: None,
                interface_version: Some("1.0.0".to_string()),
            },
            outcome: bindings::vigilo::evaluator::types::EvaluatorOutcome::Completed(
                bindings::vigilo::evaluator::types::Measurement::Binary(true),
            ),
            diagnostics: vec![bindings::vigilo::evaluator::types::DiagnosticFinding {
                severity: bindings::vigilo::evaluator::types::Severity::High,
                category: "quality".to_string(),
                reason: None,
                evidence_json: "{}".to_string(),
                tags: Vec::new(),
            }],
            metadata_json: "{}".to_string(),
        }
    }

    #[test]
    fn measurement_and_severity_mappings_cover_all_variants() {
        use bindings::vigilo::evaluator::types::{
            Measurement as WitMeasurement,
            NumericMeasurement,
            Severity as WitSeverity,
        };

        let measurements = [
            (
                WitMeasurement::Binary(true),
                Measurement::Binary { value: true },
            ),
            (
                WitMeasurement::Numeric(NumericMeasurement {
                    value: 0.5,
                    unit: Some("ratio".to_string()),
                }),
                Measurement::Numeric {
                    value: 0.5,
                    unit: Some("ratio".to_string()),
                },
            ),
            (
                WitMeasurement::Ordinal("good".to_string()),
                Measurement::Ordinal {
                    value: "good".to_string(),
                },
            ),
        ];
        for (input, expected) in measurements {
            assert_eq!(map_measurement(input), expected);
        }

        let severities = [
            (WitSeverity::None, Severity::None),
            (WitSeverity::Low, Severity::Low),
            (WitSeverity::Medium, Severity::Medium),
            (WitSeverity::High, Severity::High),
            (WitSeverity::Critical, Severity::Critical),
        ];
        for (input, expected) in severities {
            assert_eq!(map_severity(input), expected);
        }
    }
}

#[cfg(test)]
#[test]
fn http_import_requires_host_authority_and_clamps_the_execution_deadline() {
    use bindings::vigilo::evaluator::executor::{
        Host,
        HttpRequest,
    };
    use vigilo::evaluator_http::{
        Action,
        Rule,
        Snapshot,
    };
    let runtime = Wasm::new(crate::context::wasm::Config::default()).unwrap();
    let mut store = runtime.evaluator_store().unwrap();
    let request = || HttpRequest {
        method: "POST".into(),
        uri: "https://judge.example/v1".into(),
        headers: vec![],
        body: None,
        timeout_ms: None,
    };
    assert_eq!(
        store.data_mut().send_http_request(request()).unwrap_err(),
        "evaluator HTTP policy unavailable"
    );
    let id = uuid::Uuid::nil();
    store.data_mut().http_policy = Some(std::sync::Arc::new(Snapshot::new(id, vec![]).unwrap()));
    assert!(
        store
            .data_mut()
            .send_http_request(request())
            .unwrap_err()
            .contains("not granted")
    );
    store.data_mut().http_policy = Some(std::sync::Arc::new(
        Snapshot::new(
            id,
            vec![Rule {
                uri: request().uri,
                method: "POST".into(),
                action: Action::Allow,
                networks: vec![],
            }],
        )
        .unwrap(),
    ));
    assert_eq!(
        store.data_mut().send_http_request(request()).unwrap_err(),
        "evaluator HTTP invocation unavailable"
    );
    #[derive(Debug)]
    struct DeadlineCheck;
    impl vigilo::evaluator_http::transport::BlockingTransport for DeadlineCheck {
        fn send(
            &self,
            request: vigilo::evaluator_http::transport::Request,
        ) -> Result<vigilo::evaluator_http::transport::Response, String> {
            assert!(request.timeout.unwrap() <= std::time::Duration::from_secs(1));
            Ok(vigilo::evaluator_http::transport::Response {
                status: 200,
                headers: vec![],
                body: vec![],
            })
        }
    }
    store.data_mut().http_invocation = Some(std::sync::Arc::new(DeadlineCheck));
    store.data_mut().http_deadline =
        Some(std::time::Instant::now() + std::time::Duration::from_secs(1));
    let mut bounded = request();
    bounded.timeout_ms = Some(u32::MAX);
    assert_eq!(
        store.data_mut().send_http_request(bounded).unwrap().status,
        200
    );
    store.data_mut().http_deadline = Some(std::time::Instant::now());
    assert_eq!(
        store.data_mut().send_http_request(request()).unwrap_err(),
        "evaluator execution deadline exceeded"
    );
}
