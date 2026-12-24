//! Real guest for named grants, range bounds and invocation isolation.
wit_bindgen::generate!({path:"../../../../wit/evaluator/v1.0.0/evaluator.wit",world:"evaluator-world"});
use exports::vigilo::evaluator::evaluator::{
    Guest,
    Input,
    Output,
};
use vigilo::evaluator::{
    executor::read_resource,
    types::*,
};

struct Evaluator;
impl Guest for Evaluator {
    fn requirements() -> EvidenceRequirements {
        EvidenceRequirements {
            case_assets: [
                (AssetRole::Input, "sample"),
                (AssetRole::Context, "orientation"),
                (AssetRole::Expected, "answer"),
            ]
            .into_iter()
            .map(|(role, name)| AssetRequirement {
                role,
                name: name.into(),
                media_types: vec!["application/octet-stream".into()],
            })
            .collect(),
            original_body: false,
            mapped_items: false,
            content_media_types: vec![],
            tool_calls: false,
            tool_results: false,
        }
    }

    fn evaluate(input: Input) -> Result<Output, EvaluatorError> {
        let assets = input.test_case.assets;
        assert_eq!(assets.len(), 3);
        for (asset, requirement) in assets.iter().zip(Self::requirements().case_assets) {
            assert_eq!(asset.name, requirement.name);
            assert_eq!(asset.role, requirement.role);
            assert_eq!(asset.media_type, requirement.media_types[0]);
            let h = asset.resource;
            let end = asset.byte_length;
            assert!(read_resource(h, end, 1).unwrap().is_empty());
            assert!(matches!(
                read_resource(h, end + 1, 1),
                Err(ResourceReadError::OutOfBounds)
            ));
            assert!(matches!(
                read_resource(h, 0, 65537),
                Err(ResourceReadError::LimitExceeded)
            ));
            assert_eq!(
                read_resource(h, 0, 1).unwrap(),
                read_resource(h, 0, 1).unwrap()
            );
        }
        let h = assets[0].resource;
        assert_ne!(h, assets[2].resource);
        if let Ok(previous) = input.evaluator_config_json.parse::<u64>() {
            assert!(matches!(
                read_resource(previous, 0, 1),
                Err(ResourceReadError::InvalidHandle)
            ));
        }
        let mut passed = true;
        if let Some(response) = input.response_evidence {
            let actual = response.body;
            assert_ne!(h, actual.resource);
            // The distributed mixed-source fixture reuses paths and case IDs
            // across publications. Check the whole grant against the requested
            // revision independently of the agent's response.
            if input.test_case.task_type == "mixed_asset" {
                let origin = match input.test_case.input_json.as_str() {
                    r#"{"prompt":"local"}"# => "local",
                    r#"{"prompt":"bundled"}"# => "bundled",
                    _ => panic!("unexpected mixed case"),
                };
                let revision = match input.evaluator_config_json.as_str() {
                    r#""v1""# => "v1",
                    r#""v2""# => "v2",
                    _ => panic!("unexpected publication"),
                };
                for (asset, role) in assets.iter().zip(["input", "guide", "answer"]) {
                    let expected = format!("{origin}-{revision}-{role}");
                    assert_eq!(asset.byte_length, expected.len() as u64);
                    assert_eq!(
                        read_resource(asset.resource, 0, 64).unwrap(),
                        expected.as_bytes()
                    );
                }
                passed = read_resource(actual.resource, 0, 64).unwrap()
                    == format!("{origin}-{revision}-input").as_bytes();
            } else {
                passed = read_resource(h, 0, 64).unwrap()
                    == read_resource(actual.resource, 0, 64).unwrap()
                    && read_resource(assets[1].resource, 0, 64).unwrap() == b"allowed guide"
                    && read_resource(assets[2].resource, 0, 64).unwrap() == b"hidden answer";
            }
        } else {
            let offset = assets[0].byte_length - 1;
            assert_eq!(read_resource(h, offset, 2).unwrap(), [7]);
            assert_eq!(read_resource(assets[2].resource, offset, 1).unwrap(), [7]);
        }
        if input.evaluator_config_json.contains("trap") {
            panic!("fixture trap");
        }
        if input.evaluator_config_json.contains("exhaust") {
            for _ in 0..4096 {
                if read_resource(h, 0, 1).is_err() {
                    break;
                }
            }
            assert!(matches!(
                read_resource(assets[2].resource, 0, 1),
                Err(ResourceReadError::LimitExceeded)
            ));
        }
        Ok(Output {
            evaluator: EvaluatorIdentity {
                namespace: "fixture".into(),
                name: "case-asset".into(),
                version: "0.1.0".into(),
                content_hash: None,
                interface_version: Some("1.0.0".into()),
            },
            outcome: EvaluatorOutcome::Completed(Measurement::Binary(passed)),
            diagnostics: vec![],
            metadata_json: h.to_string(),
        })
    }
}
export!(Evaluator);
