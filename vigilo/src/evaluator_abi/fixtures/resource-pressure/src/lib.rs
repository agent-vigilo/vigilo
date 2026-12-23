//! Exercise the complete case grant set through the public evaluator imports.
//! Each file has its own byte marker. Report successful calls and bytes so
//! the host can independently verify the exact boundary reached by the guest.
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

struct Probe;
impl Guest for Probe {
    fn requirements() -> EvidenceRequirements {
        EvidenceRequirements {
            case_assets: [AssetRole::Input, AssetRole::Context, AssetRole::Expected]
                .into_iter()
                .flat_map(|role| {
                    (0..16).map(move |n| AssetRequirement {
                        role,
                        name: format!("file{n}"),
                        media_types: vec!["application/octet-stream".into()],
                    })
                })
                .collect(),
            original_body: true,
            mapped_items: false,
            content_media_types: vec![],
            tool_calls: false,
            tool_results: false,
        }
    }
    fn evaluate(input: Input) -> Result<Output, EvaluatorError> {
        let response = input.response_evidence.unwrap();
        let mut files = input
            .test_case
            .assets
            .into_iter()
            .enumerate()
            .map(|(n, a)| (a.resource, a.byte_length, n as u8))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 48);
        let first = files[0].0;
        files.push((response.body.resource, response.body.byte_length, 48));
        for item in response.items.unwrap_or_default() {
            let OutputItem::Message(message) = item else {
                panic!()
            };
            for part in message.content {
                let ContentSource::Resource(r) = part.source else {
                    panic!()
                };
                files.push((r.handle, r.byte_length, files.len() as u8));
            }
        }
        let mode = input.evaluator_config_json.as_str();
        let mut calls = 0;
        let mut bytes = 0u64;
        let mut limited = false;
        if let Ok(stale) = mode.parse::<u64>() {
            assert!(matches!(
                read_resource(stale, 0, 1),
                Err(ResourceReadError::InvalidHandle)
            ));
        }
        let repeated = mode == r#""repeat""#;
        let width = if mode == r#""fragment""# {
            32768
        } else {
            65536
        };
        let passes = if repeated {
            4097
        } else if mode == r#""twice""# || mode == r#""fragment""# {
            2
        } else {
            1
        };
        'scan: for _ in 0..passes {
            for &(handle, len, marker) in &files {
                let mut offset = 0;
                while offset < len {
                    let data = match read_resource(handle, offset, width) {
                        Ok(data) => data,
                        Err(ResourceReadError::LimitExceeded) => {
                            limited = true;
                            break 'scan;
                        }
                        Err(e) => panic!("unexpected read error: {e:?}"),
                    };
                    assert_eq!(data.len() as u64, (len - offset).min(width as u64));
                    assert_eq!(data[0], marker);
                    assert_eq!(data.last(), Some(&marker));
                    calls += 1;
                    bytes += data.len() as u64;
                    offset += data.len() as u64;
                    if mode == r#""trap""# {
                        #[cfg(target_arch = "wasm32")]
                        core::arch::wasm32::unreachable();
                        #[cfg(not(target_arch = "wasm32"))]
                        panic!("deliberate trap after first read")
                    }
                    if repeated {
                        continue 'scan;
                    }
                }
            }
        }
        Ok(Output {
            evaluator: EvaluatorIdentity {
                namespace: "fixture".into(),
                name: "resource-pressure".into(),
                version: "0.1.0".into(),
                content_hash: None,
                interface_version: Some("1.0.0".into()),
            },
            outcome: EvaluatorOutcome::Completed(Measurement::Binary(!limited)),
            diagnostics: vec![],
            metadata_json: format!("[{first},{calls},{bytes},{}]", files.len()),
        })
    }
}
export!(Probe);
