//! Static registry of evaluator WIT adapters supported by this host binary.
//!
//! Each adapter owns one immutable WIT contract, its generated bindings, and
//! conversion to the host's canonical evaluator input and output contracts.

use wasmtime::component::{
    Component,
    InstancePre,
};

use crate::{
    context::wasm::{
        EvaluatorHost,
        Wasm,
    },
    contracts::{
        evaluator::{
            EvaluatorInput,
            EvaluatorOutput,
        },
        evaluator_abi::EvaluatorAbiIdentity,
    },
};

#[path = "evaluator_abi/v1.rs"]
mod v1;

#[cfg(all(test, feature = "evaluator-abi-fixtures"))]
#[path = "evaluator_abi/replay_tests.rs"]
mod replay_tests;

pub(crate) trait EvaluatorAbiAdapter: Send + Sync {
    fn identity(&self) -> &'static EvaluatorAbiIdentity;

    #[cfg(test)]
    fn fixture_artifact(&self) -> &'static str;

    fn prepare(
        &self,
        runtime: &Wasm,
        component: &Component,
    ) -> anyhow::Result<InstancePre<EvaluatorHost>>;

    fn asset_requirements(
        &self,
        runtime: &Wasm,
        instance_pre: &InstancePre<EvaluatorHost>,
    ) -> anyhow::Result<Vec<vigilo::response::AssetRequirement>>;

    fn execute(
        &self,
        runtime: &Wasm,
        instance_pre: &InstancePre<EvaluatorHost>,
        input: EvaluatorInput,
    ) -> anyhow::Result<ScoringInvocation>;
}

/// Only created once the adapter calls the guest scoring export. Traps,
/// guest errors and invalid outputs still belong to that invocation.
#[derive(Debug)]
pub(crate) struct ScoringInvocation {
    pub(crate) runtime_version: &'static str,
    pub(crate) output: anyhow::Result<EvaluatorOutput>,
}

static ADAPTERS: [&dyn EvaluatorAbiAdapter; 1] = [&v1::ADAPTER];

/// A compiled component paired with its already-resolved ABI adapter.
#[derive(Clone)]
pub(crate) struct PreparedEvaluator {
    component: Component,
    instance_pre: InstancePre<EvaluatorHost>,
    adapter: &'static dyn EvaluatorAbiAdapter,
    assets: std::sync::Arc<tokio::sync::OnceCell<Vec<vigilo::response::AssetRequirement>>>,
}

impl PreparedEvaluator {
    pub(crate) fn compile(
        runtime: &Wasm,
        wasm_bytes: &[u8],
        identity: &EvaluatorAbiIdentity,
    ) -> anyhow::Result<Self> {
        let component = Component::new(runtime.engine(), wasm_bytes)?;
        let adapter = resolve_identity(identity)?;
        let instance_pre = adapter.prepare(runtime, &component)?;
        Ok(Self {
            component,
            instance_pre,
            adapter,
            assets: Default::default(),
        })
    }

    /// Discover file requirements only for asset-backed attempts. The isolated
    /// store has no HTTP or file grants. Every execution rechecks its own guest
    /// declaration against the selected grants before it can evaluate.
    pub(crate) async fn asset_requirements(
        &self,
        runtime: &Wasm,
    ) -> anyhow::Result<&[vigilo::response::AssetRequirement]> {
        let requirements = self
            .assets
            .get_or_try_init(|| async {
                let permit = runtime.acquire_evaluation_permit().await?;
                let runtime = runtime.clone();
                let instance = self.instance_pre.clone();
                let adapter = self.adapter;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    adapter.asset_requirements(&runtime, &instance)
                })
                .await?
            })
            .await?;
        Ok(requirements)
    }

    pub(crate) fn execute(
        &self,
        runtime: &Wasm,
        input: EvaluatorInput,
    ) -> anyhow::Result<EvaluatorOutput> {
        self.invoke(runtime, input)?.output
    }

    /// Setup and evidence failures occur before scoring and have no scoring runtime.
    pub(crate) fn invoke(
        &self,
        runtime: &Wasm,
        input: EvaluatorInput,
    ) -> anyhow::Result<ScoringInvocation> {
        self.adapter.execute(runtime, &self.instance_pre, input)
    }

    pub(crate) fn approximate_size(&self) -> usize {
        let range = self.component.image_range();
        range.end as usize - range.start as usize
    }

    pub(crate) fn serialize(&self) -> anyhow::Result<Vec<u8>> {
        Ok(self.component.serialize()?)
    }
}

#[cfg(test)]
pub(crate) fn current_identity() -> EvaluatorAbiIdentity {
    v1::ADAPTER.identity().clone()
}

pub(crate) fn resolve_declaration(
    package: &str,
    world: &str,
    interface: &str,
    version: &str,
) -> anyhow::Result<&'static dyn EvaluatorAbiAdapter> {
    ADAPTERS
        .iter()
        .copied()
        .find(|adapter| {
            let identity = adapter.identity();
            identity.package == package
                && identity.world == world
                && identity.interface == interface
                && identity.version == version
        })
        .ok_or_else(|| {
            let supported = ADAPTERS
                .iter()
                .map(|adapter| adapter.identity().version.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            anyhow::anyhow!(
                "unsupported evaluator ABI {}/{}@{} (world '{}'); supported versions: {}",
                package,
                interface,
                version,
                world,
                supported,
            )
        })
}

pub(crate) fn resolve_identity(
    identity: &EvaluatorAbiIdentity,
) -> anyhow::Result<&'static dyn EvaluatorAbiAdapter> {
    ADAPTERS
        .iter()
        .copied()
        .find(|adapter| adapter.identity() == identity)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "unsupported evaluator ABI {}/{}@{} (world '{}', contract hash '{}', adapter '{}')",
                identity.package,
                identity.interface,
                identity.version,
                identity.world,
                identity.contract_hash,
                identity.adapter,
            )
        })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    #[cfg(feature = "evaluator-abi-fixtures")]
    use std::{
        collections::BTreeMap,
        fs,
        path::Path,
    };

    #[cfg(feature = "evaluator-abi-fixtures")]
    use serde_json::json;

    use super::*;
    #[cfg(feature = "evaluator-abi-fixtures")]
    use crate::{
        context::wasm::Config,
        contracts::evaluator::{
            AgentOutput,
            EvaluatorInput,
            EvaluatorOutcome,
            TestCase,
        },
    };

    #[cfg(feature = "evaluator-abi-fixtures")]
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
                input: json!({"text": "neutral statement"}),
                expected: None,
                context: None,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
            },
            actual: AgentOutput {
                streamed_body: None,
                captured_body: None,
                mapping: None,
                text: Some("neutral statement".to_string()),
                structured: None,
                tool_calls: Vec::new(),
                trace: Vec::new(),
                raw: json!({}),
                metadata: json!({}),
            },
            evaluator_config: json!({}),
        }
    }

    #[test]
    fn registry_identities_and_adapter_ids_are_unique() {
        let mut declarations = HashSet::new();
        let mut adapter_ids = HashSet::new();
        let mut fixture_artifacts = HashSet::new();

        for adapter in ADAPTERS {
            let identity = adapter.identity();
            assert!(declarations.insert((
                identity.package.clone(),
                identity.world.clone(),
                identity.interface.clone(),
                identity.version.clone(),
            )));
            assert!(adapter_ids.insert(identity.adapter.clone()));
            assert!(fixture_artifacts.insert(adapter.fixture_artifact()));
        }
    }

    #[test]
    fn declaration_and_exact_identity_resolve_through_the_registry() {
        let identity = current_identity();
        assert_eq!(
            resolve_declaration(
                &identity.package,
                &identity.world,
                &identity.interface,
                &identity.version,
            )
            .unwrap()
            .identity(),
            &identity,
        );
        assert_eq!(resolve_identity(&identity).unwrap().identity(), &identity);
    }

    #[test]
    fn changed_contract_or_adapter_fails_closed() {
        let mut identity = current_identity();
        identity.contract_hash = "different".to_string();
        assert!(resolve_identity(&identity).is_err());

        identity = current_identity();
        identity.adapter = "vigilo-evaluator-v1@2".to_string();
        assert!(resolve_identity(&identity).is_err());
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn image_exact_compares_all_nine_format_pairs_and_distinguishes_errors() -> anyhow::Result<()> {
        use base64::{
            Engine,
            engine::general_purpose::STANDARD,
        };

        use crate::contracts::evaluator::{
            EvaluatorReportedError,
            Measurement,
            test_input,
        };
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let dir = root.join("evaluators/image-exact");
        let wasm = fs::read(root.join("target/wasm32-wasip2/release/image_exact.wasm"))?;
        let runtime = Wasm::new(Config::default())?;
        let evaluator = PreparedEvaluator::compile(&runtime, &wasm, &current_identity())?;
        let fixture: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.join("example-input.json"))?)?;
        let formats = [
            ("image/png", "cases/images/clockwise.png"),
            ("image/webp", "src/decode/fixtures/clockwise.webp"),
            ("image/bmp", "src/decode/fixtures/clockwise.bmp"),
        ];
        for (expected, path) in formats {
            let mut local = fixture.clone();
            local["assets"][0]["media_type"] = json!(expected);
            local["assets"][0]["base64"] = json!(STANDARD.encode(fs::read(dir.join(path))?));
            for (actual, file) in formats {
                local["response"] = json!({"content_type":actual,"base64":STANDARD.encode(fs::read(dir.join(file))?)});
                let output =
                    evaluator.execute(&runtime, test_input::decode_input(&local.to_string())?)?;
                assert!(
                    matches!(
                        output.outcome,
                        EvaluatorOutcome::Completed(Measurement::Binary { value: true })
                    ),
                    "{expected} vs {actual}"
                );
            }
        }
        let mismatch =
            test_input::decode_input(&fs::read_to_string(dir.join("example-mismatch.json"))?)?;
        assert!(matches!(
            evaluator.execute(&runtime, mismatch)?.outcome,
            EvaluatorOutcome::Completed(Measurement::Binary { value: false })
        ));
        for (field, value, code) in [
            ("response", json!(null), "missing_response_evidence"),
            (
                "response",
                json!({"base64":"AA==","content_type":"image/png"}),
                "invalid_response_image",
            ),
            (
                "response",
                json!({"base64":fixture["response"]["base64"],"content_type":"image/webp"}),
                "invalid_response_image",
            ),
            (
                "assets",
                json!([{"role":"expected","name":"reference","media_type":"image/png","base64":"AA=="}]),
                "invalid_reference_image",
            ),
            ("assets", json!([]), "missing_case_asset"),
            (
                "evaluator_config",
                json!({"max_pixels":0}),
                "invalid_image_limits",
            ),
        ] {
            let mut local = fixture.clone();
            local[field] = value;
            let error = evaluator
                .execute(&runtime, test_input::decode_input(&local.to_string())?)
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<EvaluatorReportedError>().unwrap().code,
                code
            );
        }
        Ok(())
    }
    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn media_capacity_in_real_stores() -> anyhow::Result<()> {
        super::v1::pressure::media::run(evaluator_input())
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn resource_pressure_in_real_stores() -> anyhow::Result<()> {
        super::v1::pressure::run(evaluator_input())
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn named_assets_are_exact_and_scoped_to_one_guest_invocation() -> anyhow::Result<()> {
        use crate::contracts::evaluator::{
            EvaluatorReportedError,
            test_input,
        };
        let bytes = fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/case_asset_fixture.wasm"),
        )?;
        let runtime = Wasm::new(Config {
            timeout_ms: 0,
            fuel_per_evaluation: 10_000_000_000,
            ..Config::default()
        })?;
        let evaluator = PreparedEvaluator::compile(&runtime, &bytes, &current_identity())?;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let needs = rt.block_on(evaluator.asset_requirements(&runtime))?;
        assert_eq!(needs.len(), 3);
        assert_eq!(needs, rt.block_on(evaluator.asset_requirements(&runtime))?);
        let mut local = serde_json::to_value(evaluator_input())?;
        local["assets"]=json!(needs.iter().rev().map(|d|json!({"role":d.role,"name":d.name,"media_type":d.media_types[0],"base64":"AAc="})).collect::<Vec<_>>());
        let mut input = test_input::decode_input(&local.to_string())?;
        let mut forged = serde_json::to_value(&input)?;
        forged["case_assets"] = json!([{"resource":1}]);
        assert!(
            serde_json::from_value::<EvaluatorInput>(forged)?
                .case_assets
                .is_empty()
        );
        for invalid in 0..5 {
            let mut bad = input.clone();
            match invalid {
                0 => {
                    bad.case_assets.pop();
                }
                1 => bad.case_assets[0].descriptor.role = vigilo::response::AssetRole::Input,
                2 => bad.case_assets[0].descriptor.name = "other".into(),
                3 => bad.case_assets[0].descriptor.media_type = "text/plain".into(),
                _ => bad.case_assets.push(input.case_assets[0].clone()),
            }
            let err = evaluator.execute(&runtime, bad).unwrap_err();
            assert_eq!(
                err.downcast_ref::<EvaluatorReportedError>().unwrap().code,
                "missing_case_asset"
            );
        }
        let first = evaluator.execute(&runtime, input.clone())?;
        for config in [first.metadata, json!("exhaust")] {
            input.evaluator_config = config;
            let output = evaluator.execute(&runtime, input.clone())?;
            assert!(matches!(output.outcome, EvaluatorOutcome::Completed(_)));
        }
        input.evaluator_config = json!("trap");
        let reader = std::sync::Arc::downgrade(&input.case_assets[0].reader);
        assert!(evaluator.execute(&runtime, input).is_err());
        assert!(reader.upgrade().is_none());
        Ok(())
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn all_registered_evaluator_abis_execute_in_one_host() {
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/wasm32-wasip2/release");
        let runtime = Wasm::new(Config {
            timeout_ms: 0,
            ..Config::default()
        })
        .unwrap();

        for adapter in ADAPTERS {
            let identity = adapter.identity();
            let bytes = fs::read(target.join(adapter.fixture_artifact())).unwrap_or_else(|err| {
                panic!(
                    "missing compatibility fixture for evaluator ABI {}: {}",
                    identity.version, err
                )
            });
            let evaluator = PreparedEvaluator::compile(&runtime, &bytes, identity).unwrap();
            let input = crate::contracts::evaluator::test_input::decode_input(include_str!(
                "../../evaluators/sentiment-basic-en/example-input.json"
            ))
            .unwrap();
            let output = evaluator.execute(&runtime, input).unwrap();

            assert!(matches!(output.outcome, EvaluatorOutcome::Completed(_)));
            assert_eq!(
                output.evaluator.interface_version.as_deref(),
                Some(identity.version.as_str())
            );
        }
    }
    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn sentiment_reads_mapped_ranges_and_resources_without_prompt_fallback() {
        let bytes = fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/sentiment_basic_en.wasm"),
        )
        .unwrap();
        let runtime = Wasm::new(Config {
            timeout_ms: 0,
            ..Default::default()
        })
        .unwrap();
        let evaluator = PreparedEvaluator::compile(&runtime, &bytes, &current_identity()).unwrap();
        assert!(evaluator.invoke(&runtime, evaluator_input()).is_err());
        for (representation, text, success) in [
            ("json_value", "bad ".repeat(20_000), true),
            ("base64", "YmFk".into(), true),
            ("base64", "//8=".into(), false),
            ("inline_text", "".into(), false),
        ] {
            let config = serde_json::from_value(json!({"schema_version":"1.0.0","interpretation":{"format":"json","mapping":{"items":[{"mode":"single","item":{"type":"message","content":[{"media_type":"text/plain","source":{"representation":representation,"selection":{"source": "text"}}}]}}]}}})).unwrap();
            let body = vigilo::response::CapturedBody::new(
                serde_json::to_vec(&json!({"text":text})).unwrap(),
                None,
            );
            let mut input = evaluator_input();
            input.actual.mapping = Some(std::sync::Arc::new(
                vigilo::response_mapping::map_response(&body, Some(&config), Default::default()),
            ));
            input.actual.captured_body = Some(body);
            let result = evaluator.execute(&runtime, input);
            if success {
                assert!(
                    matches!(result.unwrap().outcome, EvaluatorOutcome::Completed(crate::contracts::evaluator::Measurement::Ordinal { value }) if value == "negative")
                );
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn mapped_evidence_crosses_real_wasm_and_mapping_failure_preserves_raw_evaluation() {
        let bytes = fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/response_resource_fixture.wasm"),
        )
        .unwrap();
        let runtime = Wasm::new(Config {
            timeout_ms: 0,
            ..Default::default()
        })
        .unwrap();
        let evaluator = PreparedEvaluator::compile(&runtime, &bytes, &current_identity()).unwrap();
        let config = serde_json::from_value(json!({"schema_version":"1.0.0","interpretation":{"format":"json","mapping":{"items":[
            {"mode":"single","item":{"type":"message","content":[{"media_type":"text/plain","source":{"representation":"inline_text","selection":{"source": "text"}}}]}},
            {"mode":"single","item":{"type":"tool_call","name":{"source":"literal","value":"tool"},"arguments":{"media_type":"application/octet-stream","source":{"representation":"base64","selection":{"source": "data"}}}}}
        ]}}})).unwrap();
        for (body, mapped) in [
            (br#"{"text":"hello","data":"AP8qCg=="}"#.to_vec(), true),
            (vec![0, 255, 42, 10], false),
        ] {
            let mut input = evaluator_input();
            let body = vigilo::response::CapturedBody::new(body, None);
            let mapping =
                vigilo::response_mapping::map_response(&body, Some(&config), Default::default());
            assert_eq!(mapping.is_ok(), mapped);
            input.actual.captured_body = Some(body);
            input.actual.mapping = Some(std::sync::Arc::new(mapping));
            input.evaluator_config = if mapped {
                json!({"mapped":true})
            } else {
                json!({})
            };
            let result = evaluator.execute(&runtime, input).unwrap();
            assert!(matches!(
                result.outcome,
                EvaluatorOutcome::Completed(crate::contracts::evaluator::Measurement::Binary {
                    value: true
                })
            ));
        }
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    #[test]
    fn response_resources_cross_real_wasm_and_are_scoped_to_each_execution() {
        let bytes = fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/response_resource_fixture.wasm"),
        )
        .expect("build response-resource-fixture for wasm32-wasip2");
        let runtime = Wasm::new(Config {
            timeout_ms: 0,
            ..Config::default()
        })
        .unwrap();
        let evaluator = PreparedEvaluator::compile(&runtime, &bytes, &current_identity()).unwrap();
        assert!(
            evaluator
                .execute(&runtime, evaluator_input())
                .unwrap_err()
                .to_string()
                .contains("evidence unavailable")
        );
        let mut previous_handle = None;
        for config in [
            json!({}),
            json!({"trap":true}),
            json!({}),
            json!({"error":true}),
            json!({}),
            json!({"exit":true}),
            json!({}),
        ] {
            let mut input = evaluator_input();
            input.actual.captured_body = Some(vigilo::response::CapturedBody::new(
                vec![0, 255, 42, 10],
                Some("application/octet-stream".into()),
            ));
            input.evaluator_config = if config.as_object().is_some_and(|value| value.is_empty()) {
                previous_handle.map_or_else(|| config.clone(), |handle: u64| json!(handle))
            } else {
                config.clone()
            };
            let invocation = evaluator.invoke(&runtime, input).unwrap();
            assert_eq!(invocation.runtime_version, env!("VIGILO_WASMTIME_VERSION"));
            let result = invocation.output;
            if ["trap", "error", "exit"]
                .iter()
                .any(|key| config.get(key).is_some())
            {
                assert!(result.is_err());
            } else {
                let output = result.unwrap();
                previous_handle = output.metadata.as_u64();
                assert!(previous_handle.is_some());
                assert!(matches!(
                    output.outcome,
                    EvaluatorOutcome::Completed(crate::contracts::evaluator::Measurement::Binary {
                        value: true
                    })
                ));
            }
        }
        assert!(evaluator.invoke(&runtime, evaluator_input()).is_err());
    }
}
