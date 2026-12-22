use serde_json::{
    Value,
    json,
};
use uuid::Uuid;

use super::{
    profile::{
        AgentIdentity,
        Profile,
    },
    wire::{
        Cancellation,
        MAX_EVIDENCE_BYTES,
        MAX_OUTCOME_BYTES,
        MAX_RECEIPT_BYTES,
        Outcome,
        PollResponse,
        Receipt,
        Submission,
    },
};

const ID: &str = "a1f0784d-b6c0-4ad8-9e5a-660aec11cb5a";

fn agent() -> AgentIdentity {
    AgentIdentity {
        provider: "acme".into(),
        name: "support".into(),
        version: "1.2.0".into(),
    }
}

fn id() -> Uuid {
    ID.parse().unwrap()
}

fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}

#[test]
fn profile_response_limit_cannot_use_the_native_envelope_budget() {
    let mut profile: Profile = serde_json::from_value(json!({
        "agent": agent(),
        "harness": {"kind":"direct_probe","http":{"url":"https://example.test/submit","max_request_bytes":8388608},"completion":{"kind":"inline"}}
    })).unwrap();
    profile.harness.http_mut().max_response_bytes = Some(MAX_EVIDENCE_BYTES as u64);
    profile.validate(false).unwrap();
    for value in [4_194_305, 0, MAX_OUTCOME_BYTES as u64, u64::MAX] {
        profile.harness.http_mut().max_response_bytes = Some(value);
        assert!(profile.validate(false).is_err(), "accepted {value}");
    }
}

#[test]
fn profile_validates_explicit_choices_and_deployment_support() {
    for kind in ["direct_probe", "delegated_trial"] {
        for completion in [
            json!({"kind":"inline"}),
            json!({"kind":"polling","status_url":"https://example.test/status/{provider_reference}"}),
            json!({"kind":"callback"}),
        ] {
            let mut doc = json!({
                "agent": agent(),
                "harness": {
                    "kind":kind, "http":{"url":"https://example.test/submit"}, "completion":completion
                }
            });
            if completion["kind"] != "inline" {
                doc["harness"]["capabilities"] = json!({"idempotent_submission":false});
            }
            let profile: Profile =
                serde_yaml::from_str(&serde_yaml::to_string(&doc).unwrap()).unwrap();
            profile.validate(true).unwrap();
            assert_eq!(
                profile.validate(false).is_ok(),
                completion["kind"] != "callback"
            );

            let mut missing_kind = doc.clone();
            missing_kind["harness"]
                .as_object_mut()
                .unwrap()
                .remove("kind");
            assert!(serde_json::from_value::<Profile>(missing_kind).is_err());

            doc["harness"]["completion"]["unexpected"] = json!(true);
            assert!(serde_json::from_value::<Profile>(doc).is_err());
        }
    }
}

#[test]
fn polling_requires_capabilities_and_pins_the_reference_slot() {
    let mut doc = json!({
        "agent":agent(),
        "harness":{
            "kind":"delegated_trial",
            "http":{"url":"https://example.test/submit"},
            "completion":{"kind":"polling","status_url":"https://example.test/status?ref={provider_reference}"}
        }
    });
    assert!(
        serde_json::from_value::<Profile>(doc.clone())
            .unwrap()
            .validate(false)
            .is_err()
    );
    doc["harness"]["capabilities"] = json!({"idempotent_submission":true});
    serde_json::from_value::<Profile>(doc.clone())
        .unwrap()
        .validate(false)
        .unwrap();
    for status_url in [
        "https://{provider_reference}/status",
        "https://example.test/status?{provider_reference}=yes",
        "https://example.test/{provider_reference}suffix",
        "https://example.test/status#/{provider_reference}",
        "https://example.test/status",
    ] {
        doc["harness"]["completion"]["status_url"] = json!(status_url);
        assert!(
            serde_json::from_value::<Profile>(doc.clone())
                .unwrap()
                .validate(false)
                .is_err()
        );
    }
}

#[test]
fn native_submission_checks_shape_version_and_callback() {
    let mut doc = json!({
        "schema_version":"1.0.0","invocation_id":ID,"requested_agent":agent(),
        "deadline_at":"2026-11-19T05:30:00Z","case":{"input":{"scenario":"refund"}}
    });
    Submission::decode(&bytes(&doc), 8192, false).unwrap();
    assert!(Submission::decode(&bytes(&doc), 8192, true).is_err());
    doc["callback"] = json!({"url":"https://example.test/complete","token":"opaque-secret"});
    assert!(Submission::decode(&bytes(&doc), 8192, false).is_err());
    Submission::decode(&bytes(&doc), 8192, true).unwrap();
    doc["callback"]["url"] = json!("http://example.test/complete");
    assert!(Submission::decode(&bytes(&doc), 8192, true).is_err());
    doc.as_object_mut().unwrap().remove("callback");
    doc["case"]["expected"] = json!("private oracle");
    assert!(Submission::decode(&bytes(&doc), 8192, false).is_err());

    let duplicate = format!(
        r#"{{"schema_version":"1.0.0","schema_version":"1.0.0","invocation_id":"{ID}","status":"accepted"}}"#
    );
    assert!(Receipt::decode(duplicate.as_bytes(), id(), false).is_err());
}

#[test]
fn receipt_and_pending_have_small_distinct_shapes() {
    let mut doc = json!({"schema_version":"1.0.0","invocation_id":ID,"status":"accepted"});
    assert!(Receipt::decode(&bytes(&doc), id(), true).is_err());
    Receipt::decode(&bytes(&doc), id(), false).unwrap();
    doc["provider_reference"] = json!("é".repeat(128));
    assert_eq!(
        Receipt::decode(&bytes(&doc), id(), true)
            .unwrap()
            .provider_reference
            .unwrap()
            .len(),
        256
    );
    doc["provider_reference"] = json!("é".repeat(129));
    assert!(Receipt::decode(&bytes(&doc), id(), true).is_err());
    doc.as_object_mut().unwrap().remove("provider_reference");
    let pad = |value: &Value| {
        let mut body = bytes(value);
        body.resize(MAX_RECEIPT_BYTES + 1, b' ');
        body
    };
    assert!(Receipt::decode(&pad(&doc), id(), false).is_err());
    doc["status"] = json!("pending");
    assert!(matches!(
        PollResponse::decode(&bytes(&doc), id(), &agent(), true).unwrap(),
        PollResponse::Pending
    ));
    assert!(PollResponse::decode(&pad(&doc), id(), &agent(), true).is_err());
    assert!(PollResponse::decode(&bytes(&doc), Uuid::nil(), &agent(), true).is_err());
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), false).is_err());
}

#[test]
fn final_outcomes_enforce_variant_version_and_target() {
    let mut doc = json!({
        "schema_version":"1.0.0","invocation_id":ID,"status":"completed",
        "evidence":{"content_type":"application/octet-stream","encoding":"base64","body":"AP8="}
    });
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), true).is_err());
    let Outcome::Completed { evidence, .. } =
        Outcome::decode(&bytes(&doc), id(), &agent(), false).unwrap()
    else {
        panic!("expected completed outcome");
    };
    assert_eq!(evidence.bytes, [0, 255]);
    doc["executed_agent"] = json!(agent());
    assert!(matches!(
        PollResponse::decode(&bytes(&doc), id(), &agent(), true).unwrap(),
        PollResponse::Final(Outcome::Completed { .. })
    ));
    doc["executed_agent"]["version"] = json!("2.0.0");
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), false).is_err());
    doc["executed_agent"] = json!(agent());
    doc["schema_version"] = json!("1.0.1");
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), true).is_err());
    doc["schema_version"] = json!("1.0.0");
    doc["evidence"]["body"] = json!("***");
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), true).is_err());
    doc["evidence"]["body"] = json!("AP8=");
    doc["error"] = json!({"code":"unexpected"});
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), true).is_err());
}

#[test]
fn evidence_enforces_decoded_and_envelope_byte_limits() {
    use base64::{
        Engine,
        engine::general_purpose::STANDARD,
    };
    let mut doc = json!({
        "schema_version":"1.0.0","invocation_id":ID,"status":"completed",
        "evidence":{"content_type":"application/octet-stream","encoding":"base64","body":""}
    });
    doc["evidence"]["body"] = json!(STANDARD.encode(vec![0; MAX_EVIDENCE_BYTES]));
    Outcome::decode(&bytes(&doc), id(), &agent(), false).unwrap();
    doc["evidence"]["body"] = json!(STANDARD.encode(vec![0; MAX_EVIDENCE_BYTES + 1]));
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), false).is_err());
    doc["evidence"] = json!({"content_type":"text/plain","encoding":"utf8","body":"é"});
    let Outcome::Completed { evidence, .. } =
        Outcome::decode(&bytes(&doc), id(), &agent(), false).unwrap()
    else {
        panic!("expected completed outcome");
    };
    assert_eq!(evidence.bytes, "é".as_bytes());
    let mut body = bytes(&doc);
    doc["evidence"]["content_type"] = json!("x".repeat(1025));
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), false).is_err());
    body.resize(MAX_OUTCOME_BYTES + 1, b' ');
    assert!(Outcome::decode(&body, id(), &agent(), false).is_err());
}

#[test]
fn failed_outcomes_and_cancellation_reject_untrusted_fields() {
    let mut doc = json!({
        "schema_version":"1.0.0","invocation_id":ID,"status":"failed",
        "error":{"code":"target_unavailable","message":"é".repeat(256)}
    });
    assert!(matches!(
        Outcome::decode(&bytes(&doc), id(), &agent(), true).unwrap(),
        Outcome::Failed { .. }
    ));
    doc["error"]["message"] = json!("é".repeat(257));
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), true).is_err());
    doc["error"]["message"] = json!("failed");
    doc["error"]["retryable"] = json!(true);
    assert!(Outcome::decode(&bytes(&doc), id(), &agent(), true).is_err());
    let mut cancel = json!({"schema_version":"1.0.0","invocation_id":ID});
    Cancellation::decode(&bytes(&cancel), 8192).unwrap();
    cancel["provider_reference"] = json!("x".repeat(257));
    assert!(Cancellation::decode(&bytes(&cancel), 8192).is_err());
}

#[test]
fn provider_reported_identity_is_only_read_from_the_explicit_selector() {
    let pointer = super::selector::Selector::new("reported".into()).unwrap();
    let check = |body: &Value, required| {
        super::wire::validate_reported_agent(&bytes(body), &pointer, &agent(), required)
    };
    let elsewhere = json!({"executed_agent":agent()});
    assert!(check(&elsewhere, false).is_ok());
    assert!(check(&elsewhere, true).is_err());
    assert!(check(&json!({"reported":agent()}), true).is_ok());
    assert!(check(&json!({"reported":null}), false).is_err());
    let mut stale = agent();
    stale.version = "2.0.0".into();
    assert!(check(&json!({"reported":stale}), false).is_err());
}

#[test]
fn provider_references_are_encoded_as_data_in_the_admitted_slot() {
    use super::profile::poll_url;
    let path = poll_url(
        "https://provider.example/status/{provider_reference}",
        "a/b?c=1#fragment",
    )
    .unwrap();
    assert_eq!(
        path.as_str(),
        "https://provider.example/status/a%2Fb%3Fc%3D1%23fragment"
    );
    let query = poll_url(
        "https://provider.example/status?ref={provider_reference}",
        "a&next=evil",
    )
    .unwrap();
    assert_eq!(
        query.query_pairs().collect::<Vec<_>>(),
        [("ref".into(), "a&next=evil".into())]
    );
    assert!(poll_url("https://provider.example/status/{provider_reference}", "..").is_err());
}

#[test]
fn profile_rejects_conflicting_payload_and_protocol_settings() {
    let base = json!({"agent":agent(),"harness":{"kind":"direct_probe","http":{"url":"https://example.test/ask"},"completion":{"kind":"inline"}}});
    let validate = |value| {
        serde_json::from_value::<Profile>(value)
            .unwrap()
            .validate(true)
    };
    for name in [
        "Content-Type",
        "content-length",
        "TRANSFER-Encoding",
        "Content-Encoding",
    ] {
        let mut value = base.clone();
        value["harness"]["http"]["headers"][name] = json!("canary");
        let error = validate(value).unwrap_err();
        assert!(!error.to_string().contains("canary"));
    }
    for key in ["request", "response"] {
        let mut value = base.clone();
        value["harness"][key] = Value::Null;
        assert!(serde_json::from_value::<Profile>(value).is_err());
    }
    let mut value = base;
    value["harness"]["kind"] = json!("delegated_trial");
    value["harness"]["request"] = json!({"source":"input"});
    assert!(validate(value.clone()).is_err());
    value["harness"]["request"] = json!({"adapter":"native"});
    validate(value).unwrap();
}

#[test]
fn streamed_capture_requires_explicit_raw_inline_media() {
    let mut doc = json!({"agent":agent(),"harness":{"kind":"direct_probe","http":{"url":"https://example.test/ask"},"completion":{"kind":"inline"}}});
    for media in [
        "image/png",
        "video/mp4",
        "application/pdf",
        "audio/wav",
        "application/octet-stream",
        "application/vnd.example+binary",
        "text/plain",
        "application/json",
    ] {
        for capture in [None, Some("buffered"), Some("streamed")] {
            let mut response = json!({"media_type":media});
            if let Some(mode) = capture {
                response["capture"] = json!(mode);
            }
            doc["harness"]["response"] = response.clone();
            let profile = serde_json::from_value::<Profile>(doc.clone()).unwrap();
            profile.validate(false).unwrap();
            assert_eq!(
                profile.harness.streamed_media(),
                (capture == Some("streamed")).then_some(media)
            );
            assert_eq!(
                serde_json::to_value(profile).unwrap()["harness"]["response"],
                response
            );
        }
    }
    for response in [
        json!({"capture":null}),
        json!({"capture":"automatic"}),
        json!({"capture":"streamed"}),
        json!({"capture":"streamed","media_type":"image/*"}),
        json!({"capture":"streamed","media_type":"*/*"}),
        json!({"capture":"streamed","media_type":"text/plain; charset=utf-8"}),
        json!({"capture":"streamed","media_type":"application/json","source":"text"}),
        json!({"capture":"streamed","media_type":"application/json","mapping":{"message":"text"}}),
        json!({"capture":"streamed","media_type":"application/json","items":[{"type":"message","source":"message"}]}),
    ] {
        doc["harness"]["response"] = response.clone();
        assert!(
            serde_json::from_value::<Profile>(doc.clone()).is_err(),
            "{response}"
        );
    }
    doc["harness"]["response"] = json!({"capture":"streamed","media_type":"application/pdf"});
    for (key, value) in [
        ("kind", json!("delegated_trial")),
        ("completion", json!({"kind":"callback"})),
        (
            "completion",
            json!({"kind":"polling","status_url":"https://example.test/{provider_reference}"}),
        ),
        ("request", json!({"adapter":"native"})),
        ("require_executed_agent", json!(true)),
        ("executed_agent_source", json!("agent")),
    ] {
        let mut invalid = doc.clone();
        invalid["harness"][key] = value;
        assert!(
            serde_json::from_value::<Profile>(invalid)
                .unwrap()
                .validate(true)
                .is_err(),
            "{key}"
        );
    }
}

#[test]
fn asset_selection_is_explicit_and_separate_from_json_context() {
    let mut doc = json!({"agent":agent(),"harness":{"kind":"direct_probe","http":{"url":"https://example.test/edit"},"completion":{"kind":"inline"}}});
    let valid = |doc: &serde_json::Value| {
        serde_json::from_value::<Profile>(doc.clone()).is_ok_and(|p| p.validate(false).is_ok())
    };
    doc["harness"]["request"] = json!({"media_type":"image/png","source":"assets.input.source"});
    assert!(valid(&doc));
    for media in [
        "image/*",
        "multipart/form-data",
        "application/x-www-form-urlencoded",
    ] {
        doc["harness"]["request"]["media_type"] = json!(media);
        assert!(!valid(&doc));
    }
    doc["harness"]["request"] = json!({"media_type":"multipart/form-data","mapping":{"prompt":"input.prompt","image":"assets.input.source"}});
    assert!(valid(&doc));
    for selector in [
        "assets.expected.answer",
        "assets.input",
        "assets.input.source.path",
        "assets.context.guide",
        "assets.input[0]",
    ] {
        doc["harness"]["request"]["mapping"]["extra"] = json!(selector);
        assert!(!valid(&doc));
    }
    doc["harness"]["request"]["mapping"]["extra"] = json!("assets.context.guide");
    doc["harness"]["forward_case_context"] = json!(true);
    assert!(!valid(&doc));
    doc["harness"]["forward_case_context"] = json!(false);
    doc["harness"]["forward_context_assets"] = json!(true);
    assert!(valid(&doc));
    doc["harness"]["http"]["method"] = json!("GET");
    assert!(!valid(&doc));
    doc["harness"]["http"]["method"] = json!("POST");
    for media in [
        "application/json",
        "application/x-www-form-urlencoded",
        "text/plain",
    ] {
        doc["harness"]["request"]["media_type"] = json!(media);
        assert!(!valid(&doc));
    }
}
