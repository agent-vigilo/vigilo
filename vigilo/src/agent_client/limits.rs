//! Byte budgets for agent HTTP bodies. Worker ceilings bound optional profile
//! limits; serialization and incremental reads reject overflow before retaining
//! excess bytes. These budgets do not bound the complete worker working set.

use std::io::Write;

use vigilo::invocation::profile::HttpEndpoint;

pub(crate) const DEFAULT_BODY_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) const MAX_REQUEST_BYTES: u64 = 1024 * 1024 * 1024;
/// Buffered responses must fit the original response evidence packet.
pub(crate) const MAX_RESPONSE_BYTES: u64 = vigilo::invocation::wire::MAX_EVIDENCE_BYTES as u64;

/// Worker ceilings, or effective limits after profile validation.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_request_bytes: u64,
    pub max_response_bytes: u64,
    /// Separate opt-in ceiling for explicitly declared raw media.
    pub max_streamed_response_bytes: Option<u64>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_request_bytes: DEFAULT_BODY_BYTES,
            max_response_bytes: DEFAULT_BODY_BYTES,
            max_streamed_response_bytes: None,
        }
    }
}

impl Limits {
    /// Validate the worker independently of any profile that might lower its limits.
    pub(crate) fn validate(self) -> anyhow::Result<()> {
        self.validate_request()?;
        self.validate_response()
    }

    fn validate_request(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=MAX_REQUEST_BYTES).contains(&self.max_request_bytes),
            "runtime.agent.http.max_request_bytes={} outside HTTP request range 1..={MAX_REQUEST_BYTES}",
            self.max_request_bytes
        );
        Ok(())
    }

    fn validate_response(self) -> anyhow::Result<()> {
        if let Some(value) = self.max_streamed_response_bytes {
            let ceiling = crate::contracts::evaluator::stream::MAX_BYTES;
            anyhow::ensure!(
                (1..=ceiling).contains(&value),
                "runtime.agent.http.max_streamed_response_bytes={value} outside media spool range 1..={ceiling}"
            );
        }
        anyhow::ensure!(
            (1..=MAX_RESPONSE_BYTES).contains(&self.max_response_bytes),
            "runtime.agent.http.max_response_bytes={} outside buffered evidence range 1..={MAX_RESPONSE_BYTES}",
            self.max_response_bytes
        );
        Ok(())
    }

    /// Check evidence capacity during preparation without assuming the executing
    /// worker's process-local request serialization budget.
    pub(crate) fn resolve_response(self, profile: &HttpEndpoint) -> anyhow::Result<u64> {
        self.validate_response()?;
        resolve_override(
            "max_response_bytes",
            profile.max_response_bytes,
            self.max_response_bytes,
        )
    }

    /// Preparation validates the selected response path without assuming a
    /// particular worker's request serialization budget.
    pub(crate) fn check_response(
        self,
        profile: &crate::contracts::run::RunProfile,
    ) -> anyhow::Result<()> {
        if profile.agent.config.get("response_media_type").is_none() {
            self.resolve_response(profile.harness.http())?;
        } else {
            self.stream_limit(profile)?;
        }
        Ok(())
    }

    fn stream_limit(self, profile: &crate::contracts::run::RunProfile) -> anyhow::Result<u64> {
        self.validate_response()?;
        super::validate_request_format(profile)?;
        let cap = self.max_streamed_response_bytes.ok_or_else(|| {
            anyhow::anyhow!("raw media requires runtime.agent.http.max_streamed_response_bytes")
        })?;
        resolve_override(
            "max_response_bytes",
            profile.harness.http().max_response_bytes,
            cap,
        )
    }

    pub(crate) fn resolve_profile(
        self,
        profile: &crate::contracts::run::RunProfile,
    ) -> anyhow::Result<Self> {
        let http = profile.harness.http();
        if profile.agent.config.get("response_media_type").is_none() {
            return self.resolve(http);
        }
        self.validate_request()?;
        let limit = self.stream_limit(profile)?;
        Ok(Self {
            max_request_bytes: resolve_override(
                "max_request_bytes",
                http.max_request_bytes,
                self.max_request_bytes,
            )?,
            max_response_bytes: self.max_response_bytes,
            max_streamed_response_bytes: Some(limit),
        })
    }
    /// Reject invalid or excessive overrides before doing network I/O.
    pub(crate) fn resolve(self, profile: &HttpEndpoint) -> anyhow::Result<Self> {
        self.validate_request()?;
        Ok(Self {
            max_request_bytes: resolve_override(
                "max_request_bytes",
                profile.max_request_bytes,
                self.max_request_bytes,
            )?,
            max_response_bytes: self.resolve_response(profile)?,
            max_streamed_response_bytes: None,
        })
    }
}

fn resolve_override(name: &str, requested: Option<u64>, ceiling: u64) -> anyhow::Result<u64> {
    let value = requested.unwrap_or(ceiling);
    anyhow::ensure!(
        value > 0 && value <= ceiling,
        "harness.http.{name}={value} must be between 1 and worker ceiling {ceiling}"
    );
    Ok(value)
}

/// Collect bytes only while they fit; never append a partial oversized chunk.
pub(crate) struct Body {
    bytes: Vec<u8>,
    limit: u64,
}

impl Body {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    pub(crate) fn append(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if bytes.len() as u64 > self.limit.saturating_sub(self.bytes.len() as u64) {
            return Err(std::io::Error::other(format!(
                "agent HTTP body exceeds {} byte limit",
                self.limit
            )));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for Body {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.append(bytes)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Serialize directly into a bounded buffer rather than allocating then checking.
pub(crate) fn serialize(value: &impl serde::Serialize, limit: u64) -> anyhow::Result<Vec<u8>> {
    let mut body = Body::new(limit);
    serde_json::to_writer(&mut body, value)
        .map_err(|err| anyhow::anyhow!("agent HTTP request serialization failed: {err}"))?;
    Ok(body.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_limit_counts_encoded_bytes_and_preserves_json() {
        let value = serde_json::json!({"text":"é\n\""});
        let expected = serde_json::to_vec(&value).unwrap();
        assert_eq!(serialize(&value, expected.len() as u64).unwrap(), expected);
        assert!(serialize(&value, expected.len() as u64 - 1).is_err());
    }

    #[test]
    fn chunked_body_rejects_overflow_without_appending_and_counts_utf8() {
        let mut body = Body::new(3);
        body.append(b"a").unwrap();
        body.append("é".as_bytes()).unwrap();
        body.append(b"").unwrap();
        assert!(body.append(b"x").is_err());
        assert_eq!(body.finish(), "aé".as_bytes());
        assert!(Body::new(1).append(b"oversized first chunk").is_err());
    }

    #[test]
    fn profile_limits_default_lower_and_reject_excess_or_zero() {
        let mut profile: HttpEndpoint =
            serde_json::from_value(serde_json::json!({"url":"http://localhost"})).unwrap();
        let ceilings = Limits {
            max_request_bytes: 10,
            max_response_bytes: 20,
            ..Default::default()
        };
        assert_eq!(ceilings.resolve(&profile).unwrap().max_response_bytes, 20);
        profile.max_request_bytes = Some(10);
        profile.max_response_bytes = Some(5);
        assert_eq!(ceilings.resolve(&profile).unwrap().max_response_bytes, 5);
        profile.max_response_bytes = Some(21);
        assert!(ceilings.resolve(&profile).is_err());
        profile.max_response_bytes = Some(0);
        assert!(ceilings.resolve(&profile).is_err());
        profile.max_response_bytes = None;
        profile.max_request_bytes = Some(11);
        assert_eq!(ceilings.resolve_response(&profile).unwrap(), 20);
        assert!(ceilings.resolve(&profile).is_err());
        profile.max_request_bytes = Some(0);
        assert!(ceilings.resolve(&profile).is_err());
    }
}
