//! Explicit harness selection and completion capabilities for an invocation profile.
//! The run profile binds a single target identity to this configuration.

use anyhow::{
    Result,
    ensure,
};
use reqwest::Url;
use serde::{
    Deserialize,
    Serialize,
};

use super::payload::{
    Request,
    Response,
};

/// Maximum decoded size of an explicitly streamed inline media response.
pub const MAX_STREAMED_RESPONSE_BYTES: u64 = 16 * 1024 * 1024;

/// The exact primary target requested by the run and reported by the harness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentIdentity {
    pub provider: String,
    pub name: String,
    pub version: String,
}

impl AgentIdentity {
    /// Checks that each part of the exact target identity has a usable value.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            [&self.provider, &self.name, &self.version]
                .iter()
                .all(|part| !part.trim().is_empty() && !part.chars().any(char::is_control)),
            "invalid target agent identity"
        );
        Ok(())
    }
}

/// The target and harness binding within a run profile.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub agent: AgentIdentity,
    pub harness: Harness,
}

impl Profile {
    /// Validates endpoint shape, capability declarations and host callback availability.
    /// Deployment network and credential policy is enforced by the caller.
    pub fn validate(&self, callback_available: bool) -> Result<()> {
        self.agent.validate()?;
        self.harness.validate(callback_available)
    }
}

/// Explicitly chooses who drives the interaction with the target.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Harness {
    DirectProbe {
        #[serde(
            default,
            deserialize_with = "super::payload::present",
            skip_serializing_if = "Option::is_none"
        )]
        request: Option<Request>,
        #[serde(
            default,
            deserialize_with = "super::payload::present",
            skip_serializing_if = "Option::is_none"
        )]
        response: Option<Response>,
        http: HttpEndpoint,
        completion: Completion,
        capabilities: Option<Capabilities>,
        #[serde(default)]
        require_executed_agent: bool,
        executed_agent_source: Option<super::selector::Selector>,
        #[serde(default)]
        forward_case_context: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        forward_context_assets: bool,
    },
    DelegatedTrial {
        #[serde(
            default,
            deserialize_with = "super::payload::present",
            skip_serializing_if = "Option::is_none"
        )]
        request: Option<Request>,
        #[serde(
            default,
            deserialize_with = "super::payload::present",
            skip_serializing_if = "Option::is_none"
        )]
        response: Option<Response>,
        http: HttpEndpoint,
        completion: Completion,
        capabilities: Option<Capabilities>,
        #[serde(default)]
        forward_case_context: bool,
    },
}

impl Harness {
    pub fn request(&self) -> Option<&Request> {
        match self {
            Self::DirectProbe { request, .. } | Self::DelegatedTrial { request, .. } => {
                request.as_ref()
            }
        }
    }
    pub fn response(&self) -> Option<&Response> {
        match self {
            Self::DirectProbe { response, .. } | Self::DelegatedTrial { response, .. } => {
                response.as_ref()
            }
        }
    }
    pub fn configuration(&self) -> Option<&crate::response::ResponseConfiguration> {
        self.response().map(Response::configuration)
    }
    pub fn native(&self) -> bool {
        !self.is_inline()
            || matches!(self, Self::DelegatedTrial { .. })
            || matches!(self.request(), Some(Request::Native { .. }))
    }
    /// The selected capture path is independent of the declared content type.
    pub fn streamed_media(&self) -> Option<&str> {
        self.response()?.streamed_media()
    }

    /// Endpoint and limits for the initial invocation request.
    pub fn http(&self) -> &HttpEndpoint {
        match self {
            Self::DirectProbe { http, .. } | Self::DelegatedTrial { http, .. } => http,
        }
    }

    /// Completion delivery selected by the profile.
    pub fn completion(&self) -> &Completion {
        match self {
            Self::DirectProbe { completion, .. } | Self::DelegatedTrial { completion, .. } => {
                completion
            }
        }
    }

    /// Mutable endpoint configuration for profile builders.
    pub fn http_mut(&mut self) -> &mut HttpEndpoint {
        match self {
            Self::DirectProbe { http, .. } | Self::DelegatedTrial { http, .. } => http,
        }
    }

    /// Whether the final outcome comes back in the initial response.
    pub fn is_inline(&self) -> bool {
        match self {
            Self::DirectProbe { completion, .. } | Self::DelegatedTrial { completion, .. } => {
                matches!(completion, Completion::Inline {})
            }
        }
    }

    /// Checks the harness destinations and the selected completion requirements.
    pub fn validate(&self, callback_available: bool) -> Result<()> {
        if self.streamed_media().is_some() {
            return self.validate_streamed_media();
        }
        self.validate_endpoint(callback_available, super::wire::MAX_EVIDENCE_BYTES as u64)
    }

    /// Check an explicit request for streamed capture. The caller also validates
    /// the request format, media type and deployment's streaming ceiling.
    fn validate_streamed_media(&self) -> Result<()> {
        ensure!(
            !self.native(),
            "streamed capture requires a non-native inline Direct Probe"
        );
        ensure!(
            matches!(
                self,
                Self::DirectProbe {
                    completion: Completion::Inline {},
                    require_executed_agent: false,
                    executed_agent_source: None,
                    ..
                }
            ),
            "streamed capture requires an inline Direct Probe without identity extraction"
        );
        self.validate_endpoint(false, MAX_STREAMED_RESPONSE_BYTES)
    }

    fn validate_endpoint(&self, callback_available: bool, ceiling: u64) -> Result<()> {
        let (http, completion, capabilities) = match self {
            Self::DirectProbe {
                http,
                completion,
                capabilities,
                ..
            }
            | Self::DelegatedTrial {
                http,
                completion,
                capabilities,
                ..
            } => (http, completion, capabilities),
        };
        http.validate(ceiling)?;
        let forward_assets = matches!(
            self,
            Self::DirectProbe {
                forward_context_assets: true,
                ..
            }
        );
        ensure!(
            !forward_assets || !self.native(),
            "context assets require a non-native inline Direct Probe"
        );
        if self.request().is_some_and(|r| r.assets().next().is_some()) {
            ensure!(http.method == "POST", "asset delivery requires POST");
        }
        if let Self::DirectProbe {
            require_executed_agent,
            executed_agent_source,
            ..
        } = self
        {
            if self.native() {
                anyhow::ensure!(
                    executed_agent_source.is_none(),
                    "native outcomes have a fixed executed_agent field"
                );
            } else {
                anyhow::ensure!(
                    !require_executed_agent || executed_agent_source.is_some(),
                    "required executed_agent needs an explicit response source"
                );
            }
        }

        ensure!(
            !http.headers.keys().any(|h| [
                "content-type",
                "content-length",
                "content-encoding",
                "transfer-encoding"
            ]
            .iter()
            .any(|name| h.eq_ignore_ascii_case(name))),
            "harness.http.headers cannot override body encoding or framing"
        );
        if self.native() {
            ensure!(
                matches!(self.request(), None | Some(Request::Native { .. })),
                "harness.request requires the native protocol for deferred or delegated calls"
            );
        } else if let Self::DirectProbe {
            forward_case_context,
            ..
        } = self
        {
            if let Some(request) = self.request() {
                request.validate(*forward_case_context, forward_assets)?
            } else {
                ensure!(
                    !forward_case_context && !forward_assets,
                    "forward_case_context requires explicit context selection"
                )
            }
        }
        match completion {
            Completion::Inline {} => {
                ensure!(
                    capabilities.is_none(),
                    "inline completion has no deferred capabilities"
                );
            }
            Completion::Polling {
                status_url,
                deadline_secs,
            } => {
                validate_status_url(status_url)?;
                ensure!(
                    (1..=86_400).contains(deadline_secs),
                    "polling deadline_secs must be between 1 and 86400"
                );
            }
            Completion::Callback { deadline_secs } => {
                ensure!(callback_available, "callback ingress is unavailable");
                ensure!(
                    (1..=86_400).contains(deadline_secs),
                    "callback deadline_secs must be between 1 and 86400"
                );
            }
        }
        if !matches!(completion, Completion::Inline {}) {
            let capabilities = capabilities.as_ref().ok_or_else(|| {
                anyhow::anyhow!("deferred completion requires capability declarations")
            })?;
            if let Some(cancel) = &capabilities.cancellation {
                cancel.validate()?;
            }
        }
        Ok(())
    }
}

/// How the final outcome arrives, independently of the harness kind.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Completion {
    Inline {},
    Polling {
        status_url: String,
        #[serde(default = "default_deadline")]
        deadline_secs: u32,
    },
    Callback {
        #[serde(default = "default_deadline")]
        deadline_secs: u32,
    },
}

fn default_deadline() -> u32 {
    600
}

/// HTTP destination and optional reference to operator-provided credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpEndpoint {
    pub url: String,
    #[serde(default = "post")]
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Expose the attempt UUID to the invocation endpoint for log correlation.
    /// Off by default so ordinary requests do not identify the evaluation client.
    #[serde(default)]
    pub send_attempt_id: bool,
    pub timeout_secs: Option<u32>,
    pub max_request_bytes: Option<u64>,
    pub max_response_bytes: Option<u64>,
    pub max_retry_after_secs: Option<u32>,
}

fn post() -> String {
    "POST".into()
}

impl HttpEndpoint {
    fn validate(&self, ceiling: u64) -> Result<()> {
        if let Some(value) = self.max_response_bytes {
            ensure!(
                (1..=ceiling).contains(&value),
                "harness.http.max_response_bytes={value} outside response evidence range 1..={ceiling}"
            );
        }
        endpoint_url(&self.url)?;
        reqwest::Method::from_bytes(self.method.as_bytes())?;
        ensure!(
            self.credential
                .as_ref()
                .is_none_or(|name| !name.trim().is_empty()),
            "empty credential reference"
        );
        Ok(())
    }
}

/// Capabilities declared by a deferred integration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    pub idempotent_submission: bool,
    pub cancellation: Option<CancellationEndpoint>,
}

/// Fixed POST destination for optional best-effort remote cancellation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancellationEndpoint {
    pub url: String,
    pub credential: Option<String>,
}

impl CancellationEndpoint {
    fn validate(&self) -> Result<()> {
        endpoint_url(&self.url)?;
        ensure!(
            self.credential
                .as_ref()
                .is_none_or(|name| !name.trim().is_empty()),
            "empty credential reference"
        );
        Ok(())
    }
}

pub(super) fn endpoint_url(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| anyhow::anyhow!("invalid endpoint URL"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "endpoint must be an absolute HTTP URL without user info or fragment"
    );
    Ok(url)
}

/// Render the admitted status template with the provider reference as data.
pub fn poll_url(template: &str, reference: &str) -> Result<Url> {
    validate_status_url(template)?;
    ensure!(
        (1..=256).contains(&reference.len()),
        "invalid provider reference"
    );
    let url = endpoint_url(&template.replace("{provider_reference}", "vigilo-provider-reference"))?;
    let path_slot = url
        .path_segments()
        .is_some_and(|mut parts| parts.any(|part| part == "vigilo-provider-reference"));
    ensure!(
        !path_slot || !matches!(reference, "." | ".."),
        "dot-segment reference requires a query slot"
    );
    let mut encoded = String::new();
    use std::fmt::Write;
    for byte in reference.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte.into());
        } else {
            write!(encoded, "%{byte:02X}")?;
        }
    }
    endpoint_url(&template.replace("{provider_reference}", &encoded))
}

fn validate_status_url(template: &str) -> Result<()> {
    const SLOT: &str = "{provider_reference}";
    const MARKER: &str = "vigilo-provider-reference";
    ensure!(
        template.matches(SLOT).count() == 1 && !template.contains(MARKER),
        "status URL requires exactly one provider reference placeholder"
    );
    let url = endpoint_url(&template.replace(SLOT, MARKER))?;
    let in_path = url
        .path_segments()
        .is_some_and(|mut segments| segments.any(|segment| segment == MARKER));
    let in_query = url.query().is_some_and(|query| {
        query.split('&').any(|pair| {
            pair.split_once('=')
                .is_some_and(|(_, value)| value == MARKER)
        })
    });
    ensure!(
        in_path || in_query,
        "provider reference must occupy a path segment or query value"
    );
    Ok(())
}
