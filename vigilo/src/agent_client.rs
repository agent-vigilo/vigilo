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
//! - `vigilo_case`: the default Agent Vigilo request envelope for first-party
//!   or custom agent endpoints. It includes run/execution/attempt ids, agent
//!   identity, the case `input`, and non-oracle case metadata. It deliberately
//!   omits the expected output so agent endpoints cannot see evaluator answers.
//! - `openai_compatible_chat_completions`: an adapter for OpenAI-compatible
//!   `/v1/chat/completions` servers such as llama.cpp. It sends `model`,
//!   `messages`, `stream: false`, and selected generation options from
//!   `agent.config`.

#[path = "agent_client/failure.rs"]
pub(crate) mod failure;
use failure::{
    Failure,
    Kind,
};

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

const REQUEST_FORMAT_VIGILO_CASE: &str = "vigilo_case";
const REQUEST_FORMAT_OPENAI_COMPATIBLE_CHAT_COMPLETIONS: &str =
    "openai_compatible_chat_completions";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AgentRequestFormat {
    Native,
    /// The Vigilo case request format for custom agent endpoints.
    ///
    /// This is the default when `agent.config.request_format` is absent. The
    /// payload carries Vigilo execution metadata and case input, but not the
    /// case's expected output.
    VigiloCase,

    /// OpenAI-compatible Chat Completions payload.
    ///
    /// This is intended for endpoints that implement the OpenAI
    /// `/v1/chat/completions` wire shape, including local llama.cpp server
    /// instances. The provider is still the configured agent; this name only
    /// describes the request body format.
    OpenAiCompatibleChatCompletions,
}

impl AgentRequestFormat {
    fn from_profile(run_profile: &RunProfile) -> anyhow::Result<Self> {
        if !run_profile.harness.is_inline() {
            anyhow::ensure!(
                run_profile
                    .agent
                    .config
                    .get("request_format")
                    .is_none_or(|format| format.as_str() == Some("native")),
                "deferred invocation uses the native request format"
            );
            return Ok(Self::Native);
        }
        if matches!(run_profile.harness, Harness::DelegatedTrial { .. }) {
            anyhow::ensure!(
                run_profile.agent.config.get("request_format").is_none(),
                "delegated_trial uses the native invocation contract"
            );
            return Ok(Self::Native);
        }
        let Some(format_value) = run_profile.agent.config.get("request_format") else {
            return Ok(Self::VigiloCase);
        };
        let Some(format) = format_value.as_str() else {
            anyhow::bail!("agent.config.request_format must be a string");
        };

        match format {
            "native" => Ok(Self::Native),
            REQUEST_FORMAT_VIGILO_CASE => Ok(Self::VigiloCase),
            REQUEST_FORMAT_OPENAI_COMPATIBLE_CHAT_COMPLETIONS => {
                Ok(Self::OpenAiCompatibleChatCompletions)
            }
            other => anyhow::bail!(
                "unsupported agent.config.request_format '{}'; expected 'native', '{}' or '{}'",
                other,
                REQUEST_FORMAT_VIGILO_CASE,
                REQUEST_FORMAT_OPENAI_COMPATIBLE_CHAT_COMPLETIONS
            ),
        }
    }
}

pub(crate) fn validate_request_format(run_profile: &RunProfile) -> anyhow::Result<()> {
    requested_agent(run_profile)?;
    run_profile.harness.validate(true)?;
    if let Some(response) = &run_profile.agent.response
        && let vigilo::response::Interpretation::Json { mapping } = &response.interpretation
    {
        mapping.validate().map_err(anyhow::Error::msg)?;
    }
    let format = AgentRequestFormat::from_profile(run_profile)?;
    if let Some(media) = run_profile.agent.config.get("response_media_type") {
        anyhow::ensure!(
            matches!(media.as_str(), Some("image/png" | "video/mp4")),
            "unsupported agent.config.response_media_type"
        );
        anyhow::ensure!(
            format == AgentRequestFormat::VigiloCase
                && matches!(
                    &run_profile.harness,
                    Harness::DirectProbe {
                        require_executed_agent: false,
                        executed_agent_pointer: None,
                        ..
                    }
                )
                && run_profile.agent.response.as_ref().is_none_or(|c| matches!(
                    c.interpretation,
                    vigilo::response::Interpretation::Raw {}
                )),
            "raw media requires inline vigilo_case Direct Probe without JSON mapping or identity pointers"
        );
    }
    if let Harness::DirectProbe {
        require_executed_agent,
        executed_agent_pointer,
        ..
    } = &run_profile.harness
    {
        if format == AgentRequestFormat::Native {
            anyhow::ensure!(
                executed_agent_pointer.is_none(),
                "native outcomes have a fixed executed_agent field"
            );
        } else {
            anyhow::ensure!(
                !require_executed_agent || executed_agent_pointer.is_some(),
                "required executed_agent needs an explicit response pointer"
            );
        }
    }
    Ok(())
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

fn build_request_body(
    run_id: Uuid,
    execution_id: Uuid,
    attempt_id: Uuid,
    run_profile: &RunProfile,
    test_case: &TestCase,
) -> anyhow::Result<Value> {
    match AgentRequestFormat::from_profile(run_profile)? {
        AgentRequestFormat::Native => anyhow::bail!("native request requires a deadline"),
        AgentRequestFormat::VigiloCase => Ok(build_vigilo_case_request_body(
            run_id,
            execution_id,
            attempt_id,
            run_profile,
            test_case,
        )),
        AgentRequestFormat::OpenAiCompatibleChatCompletions => {
            build_openai_compatible_chat_completions_request_body(run_profile, test_case)
        }
    }
}

fn build_vigilo_case_request_body(
    run_id: Uuid,
    execution_id: Uuid,
    attempt_id: Uuid,
    run_profile: &RunProfile,
    test_case: &TestCase,
) -> Value {
    // Keep the default request format evaluator-safe: the case envelope mirrors
    // useful identifying metadata but excludes `expected`.
    json!({
        "run_id": run_id,
        "execution_id": execution_id,
        "attempt_id": attempt_id,
        "agent": {
            "provider": &run_profile.agent.provider,
            "name": &run_profile.agent.name,
            "version": &run_profile.agent.version,
            "model": &run_profile.agent.model,
            "config": &run_profile.agent.config,
        },
        "input": &test_case.input,
        "case": {
            "id": &test_case.id,
            "task_type": &test_case.task_type,
            "case_group": &test_case.case_group,
            "input": &test_case.input,
            "context": &test_case.context,
            "tags": &test_case.tags,
            "metadata": &test_case.metadata,
        },
    })
}

fn input_text_for_chat(test_case: &TestCase) -> anyhow::Result<String> {
    if let Some(message) = test_case.input.get("user_message").and_then(Value::as_str) {
        return Ok(message.to_string());
    }

    if let Some(prompt) = test_case.input.get("prompt").and_then(Value::as_str) {
        return Ok(prompt.to_string());
    }

    serde_json::to_string(&test_case.input)
        .map_err(|err| anyhow::anyhow!("failed to serialize case input for chat request: {}", err))
}

fn build_openai_compatible_chat_messages(
    run_profile: &RunProfile,
    test_case: &TestCase,
) -> anyhow::Result<Value> {
    let mut messages = Vec::new();
    if let Some(system_prompt) = run_profile
        .agent
        .config
        .get("system_prompt")
        .and_then(Value::as_str)
        && !system_prompt.trim().is_empty()
    {
        messages.push(json!({
            "role": "system",
            "content": system_prompt,
        }));
    }

    if let Some(input_messages) = test_case.input.get("messages") {
        let input_messages = input_messages
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("input.messages must be an array"))?;
        for message in input_messages {
            let message = message
                .as_object()
                .ok_or_else(|| anyhow::anyhow!("input.messages entries must be objects"))?;
            // This adapter only represents text messages. Silently discarding tool
            // identities or multimodal fields would change the task being evaluated.
            if message.keys().any(|key| key != "role" && key != "content") {
                anyhow::bail!("input.messages entries support only role and string content");
            }
            let role = match message.get("role") {
                None => "user",
                Some(value) => value
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("input.messages role must be a string"))?,
            };
            let content = message
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    anyhow::anyhow!("input.messages entries must include string content")
                })?;
            messages.push(json!({
                "role": role,
                "content": content,
            }));
        }
    } else {
        messages.push(json!({
            "role": "user",
            "content": input_text_for_chat(test_case)?,
        }));
    }

    Ok(Value::Array(messages))
}

fn copy_chat_completion_option(
    body: &mut serde_json::Map<String, Value>,
    config: &Value,
    key: &str,
) {
    if let Some(value) = config.get(key) {
        body.insert(key.to_string(), value.clone());
    }
}

fn build_openai_compatible_chat_completions_request_body(
    run_profile: &RunProfile,
    test_case: &TestCase,
) -> anyhow::Result<Value> {
    // This adapter intentionally builds only the OpenAI-compatible chat
    // completions body. Vigilo execution ids and oracle fields are omitted
    // because generic model servers should not need Vigilo-specific context.
    let model = run_profile
        .agent
        .model
        .as_deref()
        .unwrap_or(&run_profile.agent.name);
    let mut body = serde_json::Map::new();
    body.insert("model".to_string(), Value::String(model.to_string()));
    body.insert(
        "messages".to_string(),
        build_openai_compatible_chat_messages(run_profile, test_case)?,
    );
    body.insert("stream".to_string(), Value::Bool(false));

    let config = &run_profile.agent.config;
    for key in [
        "temperature",
        "top_p",
        "min_p",
        "max_tokens",
        "stop",
        "seed",
        "response_format",
        "presence_penalty",
        "frequency_penalty",
        "repeat_penalty",
    ] {
        copy_chat_completion_option(&mut body, config, key);
    }

    if !body.contains_key("temperature") {
        body.insert("temperature".to_string(), json!(0.0));
    } else if body.get("temperature").and_then(Value::as_f64).is_none() {
        anyhow::bail!("agent.config.temperature must be numeric when provided");
    }

    Ok(Value::Object(body))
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
    let format = AgentRequestFormat::from_profile(run_profile)?;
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
        .resolve(http)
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
    let request_body = if format == AgentRequestFormat::Native {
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
        limits::serialize(&submission, limits.max_request_bytes)
    } else {
        let request = build_request_body(run_id, execution_id, attempt_id, run_profile, test_case)
            .map_err(|err| Failure::terminal(Kind::Configuration, err))?;
        limits::serialize(&request, limits.max_request_bytes)
    }
    .map_err(|err| Failure::terminal(Kind::BodyLimit, err))?;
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
    request = request.header(http::header::CONTENT_TYPE, "application/json");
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
    request = request.header(diagnostics::REQUEST_ID_HEADER, attempt_id.to_string());
    let request = request
        .body(transport::Body::from(bytes::Bytes::from(request_body)))
        .map_err(|_| Failure::terminal(Kind::Configuration, "invalid agent HTTP request"))?;
    let writer = if let Some(media) = run_profile
        .agent
        .config
        .get("response_media_type")
        .and_then(Value::as_str)
    {
        let limit = limits
            .max_streamed_response_bytes
            .unwrap_or(limits.max_response_bytes);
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
    let response = client.execute(request, deadline).await?;
    let status = response.status();
    observation.data.http_status = Some(status.as_u16());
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
    let capture_limit = if format == AgentRequestFormat::Native && status.is_success() {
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

    if format == AgentRequestFormat::Native {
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
    if let Harness::DirectProbe {
        executed_agent_pointer: Some(pointer),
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
    if format == AgentRequestFormat::OpenAiCompatibleChatCompletions
        && let Ok(value) = serde_json::from_slice::<Value>(captured.bytes())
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

    #[test]
    fn validate_request_format_rejects_unknown_value() {
        let profile: RunProfile = serde_yaml::from_str(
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
  name: agent
  config:
    request_format: unsupported
  version: "1.0.0"
harness:
  kind: direct_probe
  completion:
    kind: inline
  http:
    url: http://agent_vigilo_agent:8080/v1/chat/completions
case_groups: []
"#,
        )
        .unwrap();

        let err = validate_request_format(&profile).unwrap_err();
        assert!(
            err.to_string().contains(
                "expected 'native', 'vigilo_case' or 'openai_compatible_chat_completions'"
            )
        );
    }

    #[test]
    fn validate_request_format_rejects_non_string_value() {
        let profile: RunProfile = serde_yaml::from_str(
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
  name: agent
  config:
    request_format: 12
  version: "1.0.0"
harness:
  kind: direct_probe
  completion:
    kind: inline
  http:
    url: http://agent_vigilo_agent:8080/v1/chat/completions
case_groups: []
"#,
        )
        .unwrap();

        let err = validate_request_format(&profile).unwrap_err();
        assert_eq!(
            err.to_string(),
            "agent.config.request_format must be a string"
        );
    }

    #[test]
    fn openai_compatible_chat_request_uses_model_and_input_message() {
        let profile: RunProfile = serde_yaml::from_str(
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
  provider: llama.cpp
  name: qwen
  model: qwen2.5-0.5b-instruct-q4_k_m.gguf
  config:
    request_format: openai_compatible_chat_completions
    system_prompt: classify sentiment
    max_tokens: 64
  version: "1.0.0"
harness:
  kind: direct_probe
  completion:
    kind: inline
  http:
    url: http://agent_vigilo_agent:8080/v1/chat/completions
case_groups: []
"#,
        )
        .unwrap();
        let test_case = TestCase {
            id: "case-1".to_string(),
            task_type: "classification".to_string(),
            case_group: None,
            input: json!({"user_message": "I love this product."}),
            expected: Some(json!({"label": "positive"})),
            context: None,
            tags: Vec::new(),
            metadata: Default::default(),
        };

        let body = build_request_body(
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
            &profile,
            &test_case,
        )
        .unwrap();

        assert_eq!(
            body.get("model").and_then(Value::as_str),
            Some("qwen2.5-0.5b-instruct-q4_k_m.gguf")
        );
        assert_eq!(
            body.pointer("/messages/1/content").and_then(Value::as_str),
            Some("I love this product.")
        );
        assert!(body.get("case").is_none());
        assert_eq!(body.get("stream").and_then(Value::as_bool), Some(false));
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

    #[test]
    fn chat_messages_reject_lossy_or_malformed_inputs() {
        let profile = fixture_profile();
        for input in [
            json!({"messages":"wrong"}),
            json!({"messages":null}),
            json!({"messages":[{"role":42,"content":"hello"}]}),
            json!({"messages":[{"role":"assistant","content":"hello","tool_calls":[]}]}),
            json!({"messages":[{"role":"tool","content":"hello","tool_call_id":"call-1"}]}),
            json!({"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}),
        ] {
            assert!(
                build_openai_compatible_chat_messages(&profile, &fixture_case(input.clone()))
                    .is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn native_request_preserves_case_input_and_context_without_oracle() {
        let case = fixture_case(
            json!({"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.invalid/image"}}]}]}),
        );
        let ids = [Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3)];
        let body = build_request_body(ids[0], ids[1], ids[2], &fixture_profile(), &case).unwrap();
        assert_eq!(body["input"], case.input);
        assert_eq!(body["case"]["input"], case.input);
        assert_eq!(body["case"]["context"], json!({"history":[1,2]}));
        assert_eq!(body["run_id"], ids[0].to_string());
        assert_eq!(body["execution_id"], ids[1].to_string());
        assert_eq!(body["attempt_id"], ids[2].to_string());
        assert!(body["case"].get("expected").is_none());
        assert!(!body.to_string().contains("must not reach the agent"));
    }

    #[test]
    fn chat_request_preserves_text_order_and_selected_options() {
        let mut profile = fixture_profile();
        profile.agent.config = json!({"request_format":"openai_compatible_chat_completions","system_prompt":"system","temperature":0.3,"top_p":0.8,"min_p":0.1,"max_tokens":64,"stop":["END"],"seed":42,"response_format":{"type":"json_object"},"presence_penalty":0.2,"frequency_penalty":0.1,"repeat_penalty":1.1});
        let case = fixture_case(
            json!({"messages":[{"role":"assistant","content":"prior"},{"content":"next"}]}),
        );
        let body = build_openai_compatible_chat_completions_request_body(&profile, &case).unwrap();
        assert_eq!(
            body["messages"],
            json!([{"role":"system","content":"system"},{"role":"assistant","content":"prior"},{"role":"user","content":"next"}])
        );
        assert_eq!(body["model"], "model");
        assert_eq!(body["stream"], false);
        for (key, value) in profile.agent.config.as_object().unwrap() {
            if key != "request_format" && key != "system_prompt" {
                assert_eq!(&body[key], value);
            }
        }
        assert!(!body.to_string().contains("must not reach the agent"));
        for (input, text) in [
            (json!({"user_message":"hello","prompt":"ignored"}), "hello"),
            (json!({"prompt":"prompt"}), "prompt"),
            (json!({"x":1}), "{\"x\":1}"),
        ] {
            assert_eq!(input_text_for_chat(&fixture_case(input)).unwrap(), text);
        }
    }
}
