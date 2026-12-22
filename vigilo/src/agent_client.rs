//! HTTP transport for inline Direct Probe and Delegated Trial.
//!
//! Invokes the target interface and captures evidence; it does not launch the
//! target process or score its response. Evaluators measure the captured evidence.
//!
//! This module owns request-format adaptation, HTTP transport, and response
//! capture without inferring response semantics. It returns bounded
//! operational diagnostics separately so the workflow can retain HTTP outcomes
//! even when later evaluator processing fails, without additional database calls.
//!
//! Supported request formats:
//!
//! - Inline Direct Probes serialize only the case input by default. Execution
//!   identity, evaluator answers, context and metadata stay outside that body.
//! - `native` uses the invocation contract for participating endpoints and
//!   harnesses, including explicitly enabled case context.
//! - `openai_compatible_chat_completions`: an adapter for OpenAI-compatible
//!   `/v1/chat/completions` servers such as llama.cpp. It sends `model`,
//!   `messages`, `stream: false`, and selected generation options from
//!   `harness.request`.

#[path = "agent_client/failure.rs"]
pub(crate) mod failure;
use failure::{
    Failure,
    Kind,
};

#[path = "agent_client/files.rs"]
pub(crate) mod files;
#[path = "agent_client/limits.rs"]
pub(crate) mod limits;

#[path = "agent_client/credentials.rs"]
pub(crate) mod credentials;

#[path = "agent_client/diagnostics.rs"]
pub(crate) mod diagnostics;

#[path = "agent_client/destination.rs"]
pub(crate) mod destination;

/// Successful output plus bounded evidence retained independently of evaluator results.
#[derive(Debug)]
pub(crate) struct Invocation {
    pub(crate) output: AgentOutput,
    pub(crate) diagnostics: diagnostics::Diagnostics,
}

/// Process services used for one invocation; contains no resolved secrets.
pub(crate) struct Services<'a> {
    pub(crate) assets: Option<std::sync::Arc<dyn files::Assets>>,
    pub(crate) client: &'a transport::Client,
    pub(crate) destination: Option<&'a destination::Guard>,
    pub(crate) limits: limits::Limits,
    pub(crate) credentials: &'a credentials::Provider,
    pub(crate) resources: Option<std::sync::Arc<vigilo::operations::resources::Request>>,
}

#[path = "agent_client/deferred.rs"]
pub(crate) mod deferred;

#[path = "agent_client/transport.rs"]
pub(crate) mod transport;

#[path = "agent_client/capture.rs"]
pub(crate) mod capture;

use std::time::Duration;

use serde_json::{
    Value,
    json,
};
use uuid::Uuid;
use vigilo::invocation::{
    profile::{
        AgentIdentity,
        Harness,
    },
    wire::{
        self,
        CaseInput,
        Outcome,
        Submission,
    },
};

use crate::contracts::{
    evaluator::{
        AgentOutput,
        TestCase,
    },
    run::RunProfile,
};

#[path = "agent_client/encode.rs"]
mod encode;

pub(crate) fn validate_request_format(run_profile: &RunProfile) -> anyhow::Result<()> {
    validate_profile(run_profile, true)
}

/// Validate the static target and payload contract before any dataset I/O.
/// Only the admitting runtime knows whether callback delivery is available.
pub(crate) fn validate_profile(
    run_profile: &RunProfile,
    callback_available: bool,
) -> anyhow::Result<()> {
    requested_agent(run_profile)?;
    run_profile.harness.validate(callback_available)
}

pub(crate) fn requested_agent(profile: &RunProfile) -> anyhow::Result<AgentIdentity> {
    let agent = &profile.agent;
    let identity = AgentIdentity {
        provider: agent.provider.clone(),
        name: agent.name.clone(),
        version: agent
            .version
            .clone()
            .ok_or_else(|| anyhow::anyhow!("agent.version is required"))?,
    };
    identity.validate()?;
    Ok(identity)
}

pub(crate) fn check_media(profile: &RunProfile, actual: Option<&str>) -> Result<(), Failure> {
    if profile
        .harness
        .response()
        .is_some_and(|response| !response.accepts(actual))
    {
        return Err(Failure::terminal(
            Kind::InvalidResponse,
            "harness.response.media_type does not match successful evidence",
        ));
    }
    Ok(())
}

fn response_body_excerpt(body: &str) -> String {
    const MAX_ERROR_BODY_CHARS: usize = 512;
    body.chars().take(MAX_ERROR_BODY_CHARS).collect()
}

/// Preserve complete response bytes without guessing a provider envelope.
pub(crate) fn captured_output(body: vigilo::response::CapturedBody) -> AgentOutput {
    AgentOutput {
        streamed_body: None,
        captured_body: Some(body),
        mapping: None,
        text: None,
        structured: None,
        tool_calls: Vec::new(),
        trace: Vec::new(),
        raw: json!({}),
        metadata: json!({}),
    }
}

/// Attach bounded evidence to every typed outcome without changing retry policy.
pub(crate) async fn invoke(
    services: Services<'_>,
    run_id: Uuid,
    execution_id: Uuid,
    attempt_id: Uuid,
    run_profile: &RunProfile,
    test_case: &TestCase,
) -> anyhow::Result<Invocation> {
    let mut observation = diagnostics::Observation::new(
        run_id,
        execution_id,
        attempt_id,
        &run_profile.harness.http().url,
    );
    let result = invoke_inner(
        services,
        run_id,
        execution_id,
        attempt_id,
        run_profile,
        test_case,
        &mut observation,
    )
    .await;
    match result {
        Ok(output) => Ok(Invocation {
            output,
            diagnostics: observation.finish(None),
        }),
        Err(error) => match error.downcast::<Failure>() {
            Ok(mut failure) => {
                failure.invocation = Some(Box::new(observation.finish(Some(failure.kind))));
                Err(failure.into())
            }
            Err(error) => Err(error),
        },
    }
}

async fn invoke_inner(
    services: Services<'_>,
    run_id: Uuid,
    execution_id: Uuid,
    attempt_id: Uuid,
    run_profile: &RunProfile,
    test_case: &TestCase,
    observation: &mut diagnostics::Observation,
) -> anyhow::Result<AgentOutput> {
    anyhow::ensure!(
        run_profile.harness.is_inline(),
        "inline invocation requires inline completion"
    );
    validate_request_format(run_profile)
        .map_err(|err| Failure::terminal(Kind::Configuration, err))?;
    let http = run_profile.harness.http();

    if http
        .headers
        .keys()
        .any(|name| name.eq_ignore_ascii_case(diagnostics::REQUEST_ID_HEADER))
    {
        return Err(Failure::terminal(
            Kind::Configuration,
            "profile overrides the host attempt correlation header",
        )
        .into());
    }
    let limits = services
        .limits
        .resolve_profile(run_profile)
        .map_err(|err| Failure::terminal(Kind::Configuration, err))?;
    let max_retry_after = http
        .max_retry_after_secs
        .unwrap_or(failure::DEFAULT_MAX_RETRY_AFTER_SECS);
    if max_retry_after == 0 || max_retry_after > failure::MAX_RETRY_AFTER_SECS {
        return Err(Failure::terminal(
            Kind::Configuration,
            "harness.http.max_retry_after_secs must be between 1 and 86400",
        )
        .into());
    }
    let timeout_secs = http
        .timeout_secs
        .unwrap_or(run_profile.defaults.request_timeout_secs);
    if timeout_secs == 0 {
        return Err(Failure::terminal(
            Kind::Configuration,
            "agent HTTP timeout_secs must be greater than zero",
        )
        .into());
    }

    let method = http.method.parse::<http::Method>().map_err(|err| {
        Failure::terminal(
            Kind::Configuration,
            format!("invalid agent HTTP method: {err}"),
        )
    })?;

    // Resolve only after the request is serialized and bounded. Credentials are
    // added to transport headers, never the profile or evaluator payload.
    let forward_context = match &run_profile.harness {
        Harness::DirectProbe {
            forward_case_context,
            ..
        }
        | Harness::DelegatedTrial {
            forward_case_context,
            ..
        } => *forward_case_context,
    };
    let request_profile = run_profile.harness.request();
    let file_request = request_profile.is_some_and(files::handles);
    let (content_type, request_body) = if run_profile.harness.native() {
        let submission = Submission {
            schema_version: wire::SCHEMA_VERSION.into(),
            invocation_id: attempt_id,
            requested_agent: requested_agent(run_profile)?,
            deadline_at: (chrono::Utc::now() + chrono::TimeDelta::seconds(i64::from(timeout_secs)))
                .fixed_offset(),
            case: CaseInput {
                input: test_case.input.clone(),
                context: test_case.context.clone().filter(|_| forward_context),
            },
            callback: None,
        };
        (
            "application/json".to_string(),
            limits::serialize(&submission, limits.max_request_bytes)
                .map(bytes::Bytes::from)
                .map(transport::Body::from)
                .map_err(|err| Failure::terminal(Kind::BodyLimit, err))?,
        )
    } else if let Some(request) = request_profile.filter(|_| file_request) {
        tokio::time::timeout(
            Duration::from_secs(u64::from(timeout_secs)),
            files::encode(
                request,
                test_case,
                forward_context,
                services.assets,
                limits.max_request_bytes,
            ),
        )
        .await
        .map_err(|_| Failure::timeout("asset request preparation timed out"))??
    } else {
        let (media, bytes) = encode::encode(
            run_profile.harness.request(),
            test_case,
            forward_context,
            limits.max_request_bytes,
        )?;
        (media, transport::Body::from(bytes::Bytes::from(bytes)))
    };
    let timeout = Duration::from_secs(u64::from(timeout_secs));
    let checked_deadline = tokio::time::Instant::now() + timeout;
    let mut request = services.client.request(method, &http.url)?;
    let pinned = if let Some(guard) = services.destination {
        Some(
            guard
                .authorize(
                    &http.url,
                    &http.headers,
                    services
                        .resources
                        .as_ref()
                        .map(|request| request.tenant_id()),
                    run_id,
                    checked_deadline,
                )
                .await?,
        )
    } else {
        None
    };
    let resolved = match http.credential.as_deref() {
        Some(reference) => Some(
            services
                .credentials
                .resolve(
                    reference,
                    &http.url,
                    &http.headers,
                    credentials::Execution {
                        resources: services.resources.clone(),
                        run_id,
                        execution_id,
                        attempt_id,
                    },
                )
                .await?,
        ),
        None => None,
    };
    let checked = pinned.is_some();
    let client = services.client.exchange(pinned, resolved.is_some());
    let now = tokio::time::Instant::now();
    let deadline = if checked {
        if checked_deadline <= now {
            return Err(Failure::timeout("agent HTTP deadline exceeded").into());
        }
        checked_deadline
    } else {
        now + timeout
    };
    request = request.header(http::header::CONTENT_TYPE, content_type);
    for (name, value) in &http.headers {
        request = request.header(name, value);
    }

    if let Some(resolved) = resolved {
        resolved.check_validity()?;
        if resolved.name.as_str() == diagnostics::REQUEST_ID_HEADER {
            return Err(Failure::terminal(
                Kind::Configuration,
                "credential binding overrides the host attempt correlation header",
            )
            .into());
        }
        request = request.header(resolved.name, resolved.value);
    }
    if http.send_attempt_id {
        request = request.header(diagnostics::REQUEST_ID_HEADER, attempt_id.to_string());
    }
    let upload_complete = request_body.completion();
    let request = request
        .body(request_body)
        .map_err(|_| Failure::terminal(Kind::Configuration, "invalid agent HTTP request"))?;
    let writer = if let Some(media) = run_profile.harness.streamed_media() {
        let limit = limits
            .max_streamed_response_bytes
            .ok_or_else(|| Failure::terminal(Kind::Configuration, "media capture is disabled"))?;
        let writer = tokio::time::timeout_at(
            deadline,
            crate::contracts::evaluator::stream::Writer::start(media, limit),
        )
        .await
        .map_err(|_| Failure::timeout("media spool admission timed out"))?
        .map_err(|_| Failure::terminal(Kind::Transport, "media spool unavailable"))?;
        Some((writer, limit))
    } else {
        None
    };
    observation.start_http();
    let response = if run_profile.harness.native() || file_request {
        client.execute_once(request, deadline).await?
    } else {
        client.execute(request, deadline).await?
    };
    let status = response.status();
    observation.data.http_status = Some(status.as_u16());
    if status.is_success()
        && upload_complete.is_some_and(|flag| !flag.load(std::sync::atomic::Ordering::Acquire))
    {
        return Err(Failure::terminal(
            Kind::InvalidResponse,
            "agent responded before request body completed",
        )
        .with_status(status.as_u16())
        .into());
    }
    observation.data.tls = response
        .extensions()
        .get::<crate::tls::Negotiation>()
        .cloned();
    let http_failure = (!status.is_success()).then(|| {
        Failure::http(
            status.as_u16(),
            response
                .headers()
                .get(http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            chrono::Utc::now(),
            max_retry_after,
        )
    });
    if status.is_success()
        && let Some((writer, limit)) = writer
    {
        let body = capture::stream(response, limit, deadline, writer).await?;
        observation.finish_http();
        let mut output: AgentOutput = serde_json::from_value(json!({}))?;
        output.streamed_body = Some(body);
        return Ok(output);
    }
    let capture_limit = if run_profile.harness.native() && status.is_success() {
        wire::MAX_OUTCOME_BYTES as u64
    } else {
        limits.max_response_bytes
    };
    let captured = capture::collect(response, capture_limit, deadline)
        .await
        .map_err(|error| {
            if error.kind == Kind::BodyLimit {
                error
            } else {
                http_failure.clone().unwrap_or(error)
            }
        })?;
    observation.finish_http();

    if let Some(failure) = http_failure {
        return Err(if http.credential.is_some() {
            // Authenticated endpoints may echo credentials in error bodies.
            failure
        } else {
            let bytes = captured.bytes();
            let bytes = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes);
            failure.with_excerpt(&response_body_excerpt(&String::from_utf8_lossy(bytes)))
        }
        .into());
    }

    if run_profile.harness.native() {
        let require_agent = match &run_profile.harness {
            Harness::DelegatedTrial { .. } => true,
            Harness::DirectProbe {
                require_executed_agent,
                ..
            } => *require_executed_agent,
        };
        return match Outcome::decode(
            captured.bytes(),
            attempt_id,
            &requested_agent(run_profile)?,
            require_agent,
        )
        .map_err(|error| {
            Failure::terminal(Kind::InvalidResponse, error).with_status(status.as_u16())
        })? {
            Outcome::Completed { evidence, .. } => {
                if evidence.bytes.len() as u64 > limits.max_response_bytes {
                    return Err(Failure::terminal(
                        Kind::BodyLimit,
                        "native evidence exceeds configured response limit",
                    )
                    .with_status(status.as_u16())
                    .into());
                }
                check_media(run_profile, Some(&evidence.content_type))
                    .map_err(|e| e.with_status(status.as_u16()))?;
                Ok(captured_output(vigilo::response::CapturedBody::new(
                    evidence.bytes,
                    Some(evidence.content_type),
                )))
            }
            Outcome::Failed { .. } => Err(Failure::terminal(
                Kind::RemoteFailure,
                "remote invocation reported failure",
            )
            .with_status(status.as_u16())
            .into()),
        };
    }
    check_media(run_profile, captured.content_type())
        .map_err(|e| e.with_status(status.as_u16()))?;
    if let Harness::DirectProbe {
        executed_agent_source: Some(pointer),
        require_executed_agent,
        ..
    } = &run_profile.harness
    {
        wire::validate_reported_agent(
            captured.bytes(),
            pointer,
            &requested_agent(run_profile)?,
            *require_executed_agent,
        )
        .map_err(|error| {
            Failure::terminal(Kind::InvalidResponse, error).with_status(status.as_u16())
        })?;
    }

    // Provider usage is independent of the evidence contract.
    if matches!(
        run_profile.harness.request(),
        Some(vigilo::invocation::payload::Request::Chat(_))
    ) && let Ok(value) = serde_json::from_slice::<Value>(captured.bytes())
    {
        observation.data.usage = diagnostics::chat_usage(&value);
    }
    Ok(captured_output(captured))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captured_output_does_not_infer_or_decode_response_shapes() {
        for bytes in [
            b"{invalid".as_slice(),
            b"",
            &[0xff, 0],
            br#"{"text":"secret","choices":[]}"#,
        ] {
            let output = captured_output(vigilo::response::CapturedBody::new(bytes.to_vec(), None));
            assert_eq!(output.captured_body.unwrap().bytes(), bytes);
            assert!(output.text.is_none());
            assert!(output.structured.is_none());
            assert!(output.mapping.is_none());
            assert_eq!(output.raw, json!({}));
            assert_eq!(output.metadata, json!({}));
        }
    }

    fn fixture_profile() -> RunProfile {
        serde_yaml::from_str(
            r#"
profile_id: p
profile_version: 1
description: d
defaults:
  max_attempts: 1
  request_timeout_secs: 30
  fail_on_any_blocking_failure: true
  min_execution_score: 0.5
persistence:
  mode: full
  persist_raw_outputs: all
  persist_evaluator_evidence: true
agent:
  provider: example
  name: model
  version: "1.0.0"
harness:
  kind: direct_probe
  completion:
    kind: inline
  http:
    url: http://localhost/invoke
case_groups: []
"#,
        )
        .unwrap()
    }

    fn fixture_case(input: Value) -> TestCase {
        TestCase {
            id: "case".into(),
            task_type: "test".into(),
            case_group: None,
            input,
            expected: Some(json!({"oracle":"must not reach the agent"})),
            context: Some(json!({"history":[1,2]})),
            tags: vec!["tag".into()],
            metadata: Default::default(),
        }
    }

    fn configured(request: Value, forward: bool) -> anyhow::Result<RunProfile> {
        let mut profile = serde_json::to_value(fixture_profile())?;
        profile["harness"]["request"] = request;
        profile["harness"]["forward_case_context"] = json!(forward);
        let profile = serde_json::from_value(profile)?;
        validate_request_format(&profile)?;
        Ok(profile)
    }

    #[test]
    fn request_configuration_rejects_ambiguous_or_inaccessible_fields() {
        for request in [
            json!({"source":null}),
            json!({"mapping":null}),
            json!({"adapter":"unsupported"}),
            json!({"guess":true}),
            json!({"source":"expected.answer"}),
            json!({"source":"[\"metadata\"]"}),
            json!({"source":"assets.input.file"}),
            json!({"source":"input","mapping":{"x":"input"}}),
            json!({"mapping":{"x":"input","x.y":"input"}}),
            json!({"mapping":{"x":"input","[\"x\"]":"input"}}),
            json!({"mapping":{"x[0]":"input"}}),
            json!({"mapping":{}}),
            json!({"media_type":"application/xml"}),
            json!({"media_type":"multipart/form-data","mapping":{"x\r":"input"}}),
            json!({"source":"context.secret"}),
            json!({"adapter":"openai_compatible_chat_completions","source":"input"}),
        ] {
            assert!(configured(request.clone(), false).is_err(), "{request}")
        }
        assert!(configured(json!({}), true).is_err());
        assert!(configured(json!({"adapter":"native"}), true).is_ok());
        for key in ["model", "config", "response"] {
            let mut p = serde_json::to_value(fixture_profile()).unwrap();
            p["agent"][key] = json!({});
            assert!(serde_json::from_value::<RunProfile>(p).is_err());
        }
    }
    #[test]
    fn encoders_select_only_authorized_fields_and_charge_wire_bytes() {
        let mut case =
            fixture_case(json!({"a.b":[null,true,{"x":42}],"prompt":" é+&\n","secret":"never"}));
        case.context = Some(json!({"tag":"safe","secret":"never"}));
        for (request, forward, expected) in [
            (
                json!({"mapping":{"msg.data":"input[\"a.b\"]","tag":"context.tag"}}),
                true,
                r#"{"msg":{"data":[null,true,{"x":42}]},"tag":"safe"}"#,
            ),
            (json!({"source":"input[\"a.b\"][0]"}), false, "null"),
            (
                json!({"source":"input.prompt","media_type":"text/plain"}),
                false,
                " é+&\n",
            ),
            (
                json!({"mapping":{"q.text":"input.prompt"},"media_type":"application/x-www-form-urlencoded"}),
                false,
                "q.text=+%C3%A9%2B%26%0A",
            ),
        ] {
            let p = configured(request, forward).unwrap();
            let encode = |n| encode::encode(p.harness.request(), &case, forward, n);
            assert_eq!(
                encode(expected.len() as u64).unwrap().1,
                expected.as_bytes()
            );
            assert!(encode(expected.len() as u64 - 1).is_err());
        }
        for source in [
            "input.missing",
            "input[\"a.b\"][3]",
            "input[\"a.b\"][0]",
            "input.prompt.key",
        ] {
            let p = configured(json!({"source":source,"media_type":"text/plain"}), false).unwrap();
            let e = encode::encode(p.harness.request(), &case, false, 500).unwrap_err();
            assert!(!e.to_string().contains("never"));
        }
    }
    #[test]
    fn chat_requires_a_selected_string_and_explicit_model() {
        let p=configured(json!({"adapter":"openai_compatible_chat_completions","model":"requested","source":"input.prompt","system_prompt":"system","max_tokens":42}),false).unwrap();
        let encode = |v| encode::encode(p.harness.request(), &fixture_case(v), false, 2048);
        let (_, body) = encode(json!({"prompt":"hi","user_message":"ignored"})).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"model":"requested","stream":false,"max_tokens":42,"messages":[{"role":"system","content":"system"},{"role":"user","content":"hi"}]})
        );
        for v in [
            json!({"user_message":"ignored"}),
            json!({"prompt":42}),
            json!({"prompt":[{"content":"hi"}]}),
        ] {
            assert!(encode(v).is_err());
        }
    }

    #[test]
    fn chat_history_requires_one_explicit_authorized_selector() {
        let base = json!({"adapter":"openai_compatible_chat_completions","model":"model"});
        for invalid in [
            json!({}),
            json!({"messages":"input","source":"input.prompt"}),
            json!({"messages":null}),
            json!({"messages":"expected.history"}),
            json!({"messages":"context.history"}),
            json!({"messages":"input","mapping":{"a":"input"}}),
            json!({"messages":"input","max_tokens":0}),
            json!({"messages":"input","stream":true}),
            json!({"messages":"input","temperature":"0.2"}),
            json!({"messages":"input","stop":[1]}),
            json!({"messages":"input","media_type":"text/plain"}),
        ] {
            let mut request = base.clone();
            request
                .as_object_mut()
                .unwrap()
                .extend(invalid.as_object().unwrap().clone());
            assert!(configured(request, false).is_err(), "{invalid}");
        }
        let mut request = base;
        request["messages"] = json!("context.history");
        let p = configured(request, true).unwrap();
        let mut case = fixture_case(json!({"prompt":"never"}));
        let history =
            json!([{"role":"developer","content":"rules"},{"role":"user","content":" hi\n"}]);
        case.context = Some(json!({"history":history,"other":"never"}));
        let expected = json!({"model":"model","messages":history,"stream":false});
        let size = serde_json::to_vec(&expected).unwrap().len() as u64;
        let encode = |n| encode::encode(p.harness.request(), &case, true, n);
        assert_eq!(
            serde_json::from_slice::<Value>(&encode(size).unwrap().1).unwrap(),
            expected
        );
        assert_eq!(encode(size - 1).unwrap_err().kind, Kind::BodyLimit);
    }

    #[test]
    fn chat_history_rejects_lossy_and_incomplete_messages_without_echoing_values() {
        let p=configured(json!({"adapter":"openai_compatible_chat_completions","model":"router","messages":"input.history"}),false).unwrap();
        for history in [
            json!(null),
            json!("canary"),
            json!([]),
            json!([null]),
            json!([{"content":"canary"}]),
            json!([{"role":"user","content":42}]),
            json!([{"role":"unknown","content":"canary"}]),
            json!([{"role":"assistant","content":"canary","tool_calls":[]}]),
            json!([{"role":"user","content":[{"type":"text","text":"canary"}]}]),
            json!([{"role":"user","content":"ok"},{"role":"tool","content":"canary"}]),
        ] {
            let case = fixture_case(json!({"history":history,"user_message":"canary"}));
            let err = encode::encode(p.harness.request(), &case, false, 4096).unwrap_err();
            assert_eq!(err.kind, Kind::Configuration);
            assert!(err.to_string().contains("harness.request.messages"));
            assert!(!err.to_string().contains("canary"));
        }
    }
}
