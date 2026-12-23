//! Deterministic image comparison. Read only the named reference and original
//! response through invocation handles. Invalid images never produce a score.
mod decode;
wit_bindgen::generate!({path:"../../vigilo/wit/evaluator/v1.0.0/evaluator.wit",world:"evaluator-world"});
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
fn error(code: &str, message: &str) -> EvaluatorError {
    EvaluatorError {
        code: code.into(),
        message: message.into(),
    }
}

fn read_image(
    handle: u64,
    length: u64,
    media: &str,
    limits: &decode::Limits,
    code: &str,
) -> Result<decode::Image, EvaluatorError> {
    if !(1..=16 * 1024 * 1024).contains(&length) {
        return Err(error(
            code,
            "expected 1 byte to 16 MiB of encoded image data",
        ));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length as usize)
        .map_err(|_| error(code, "insufficient image memory"))?;
    while (bytes.len() as u64) < length {
        let count = (length - bytes.len() as u64).min(65536) as u32;
        let block = read_resource(handle, bytes.len() as u64, count)
            .map_err(|_| error("image_read_error", "resource read failed"))?;
        if block.len() != count as usize {
            return Err(error("image_read_error", "short resource read"));
        }
        bytes.extend_from_slice(&block);
    }
    decode::image(bytes, media, limits).map_err(|why| error(code, why))
}

impl Guest for Evaluator {
    fn requirements() -> EvidenceRequirements {
        EvidenceRequirements {
            case_assets: vec![AssetRequirement {
                role: AssetRole::Expected,
                name: "reference".into(),
                media_types: decode::TYPES.iter().map(|s| s.to_string()).collect(),
            }],
            original_body: true,
            mapped_items: false,
            content_media_types: vec![],
            tool_calls: false,
            tool_results: false,
        }
    }
    fn evaluate(input: Input) -> Result<Output, EvaluatorError> {
        let limits = decode::Limits::parse(&input.evaluator_config_json)
            .map_err(|e| error("invalid_image_limits", e))?;
        let reference = input
            .test_case
            .assets
            .first()
            .ok_or_else(|| error("missing_case_asset", "expected reference image"))?;
        let actual = input
            .response_evidence
            .ok_or_else(|| error("missing_response_evidence", "expected image response"))?
            .body;
        let media = actual
            .content_type
            .as_deref()
            .map(str::trim)
            .ok_or_else(|| error("invalid_response_image", "missing Content-Type"))?;
        let expected = read_image(
            reference.resource,
            reference.byte_length,
            &reference.media_type,
            &limits,
            "invalid_reference_image",
        )?;
        let observed = read_image(
            actual.resource,
            actual.byte_length,
            media,
            &limits,
            "invalid_response_image",
        )?;
        Ok(Output {
            evaluator: EvaluatorIdentity {
                namespace: "vigilo".into(),
                name: env!("CARGO_PKG_NAME").into(),
                version: env!("CARGO_PKG_VERSION").into(),
                content_hash: None,
                interface_version: Some("1.0.0".into()),
            },
            outcome: EvaluatorOutcome::Completed(Measurement::Binary(expected == observed)),
            diagnostics: vec![],
            metadata_json: "{}".into(),
        })
    }
}
export!(Evaluator);
