//! Real Wasm fixture exercising scoped resource reads through the evaluator ABI.
//! This component is test-only and has no publication or provider dependencies.
wit_bindgen::generate!({path: "../../../wit/evaluator/v1.0.0/evaluator.wit", world: "evaluator-world"});
use exports::vigilo::evaluator::evaluator::{
    Guest,
    Input,
    Output,
};
use vigilo::evaluator::{
    executor,
    types::*,
};

struct Evaluator;
impl Guest for Evaluator {
    fn requirements() -> EvidenceRequirements {
        EvidenceRequirements {
            case_assets: vec![],
            original_body: true,
            mapped_items: false,
            content_media_types: vec![],
            tool_calls: false,
            tool_results: false,
        }
    }

    fn evaluate(input: Input) -> Result<Output, EvaluatorError> {
        if input.evaluator_config_json == r#"{"exit":true}"# {
            std::process::exit(23);
        }
        let evidence = input.response_evidence.expect("required evidence");
        let body = evidence.body;
        let mapped = input.evaluator_config_json.contains("mapped");
        if mapped {
            let items = evidence.items.expect("mapped items");
            assert_eq!(items.len(), 2);
            let OutputItem::Message(message) = &items[0] else {
                panic!("message order")
            };
            let ContentSource::InlineText(text) = &message.content[0].source else {
                panic!("inline text")
            };
            assert_eq!(text, "hello");
            let OutputItem::ToolCall(call) = &items[1] else {
                panic!("tool order")
            };
            let ContentSource::Resource(resource) = &call.arguments.source else {
                panic!("decoded resource")
            };
            assert_eq!(
                executor::read_resource(resource.handle, 0, 4).unwrap(),
                [0, 255, 42, 10]
            );
        }
        let handle = body.resource;
        if let Ok(foreign) = input.evaluator_config_json.parse::<u64>() {
            assert!(matches!(
                executor::read_resource(foreign, 0, 1),
                Err(ResourceReadError::InvalidHandle)
            ));
        }
        assert!(matches!(
            executor::read_resource(handle, 0, 0),
            Err(ResourceReadError::LimitExceeded)
        ));
        assert!(matches!(
            executor::read_resource(handle, 0, 65537),
            Err(ResourceReadError::LimitExceeded)
        ));
        assert!(matches!(
            executor::read_resource(handle, u64::MAX, 1),
            Err(ResourceReadError::OutOfBounds)
        ));
        assert!(matches!(
            executor::read_resource(0, 0, 1),
            Err(ResourceReadError::InvalidHandle)
        ));
        assert!(
            executor::read_resource(handle, body.byte_length, 1)
                .unwrap()
                .is_empty()
        );
        // Only the four-byte ABI sample needs fragmented three-byte reads.
        // Replay replaces the digest pin with a prior handle to test isolation,
        // so the read size must remain bounded independently of the config.
        let tiny = body.byte_length <= 4;
        let check_digest = !tiny || input.evaluator_config_json.starts_with('"');
        let mut hash = blake3::Hasher::new();
        let mut bytes = Vec::new();
        let mut offset = 0;
        while offset < body.byte_length {
            let chunk =
                executor::read_resource(handle, offset, if tiny { 3 } else { 65536 }).unwrap();
            assert!(!chunk.is_empty());
            offset += chunk.len() as u64;
            if check_digest {
                hash.update(&chunk);
            } else {
                bytes.extend(chunk);
            }
        }
        if input.evaluator_config_json.contains("trap") {
            panic!("requested fixture trap");
        }
        if input.evaluator_config_json.contains("error") {
            return Err(EvaluatorError {
                code: "fixture_error".into(),
                message: "requested fixture error".into(),
            });
        }
        Ok(Output {
            evaluator: EvaluatorIdentity {
                namespace: "fixture".into(),
                name: "response-resource".into(),
                version: "0.1.0".into(),
                content_hash: None,
                interface_version: Some("1.0.0".into()),
            },
            outcome: EvaluatorOutcome::Completed(Measurement::Binary(if mapped {
                true
            } else if check_digest {
                let expected = format!(
                    r#""{}:{}:{}""#,
                    body.content_type.as_deref().unwrap_or_default(),
                    body.byte_length,
                    hash.finalize().to_hex()
                );
                input.evaluator_config_json == expected
            } else {
                bytes == [0, 255, 42, 10]
            })),
            diagnostics: vec![],
            metadata_json: handle.to_string(),
        })
    }
}
export!(Evaluator);
