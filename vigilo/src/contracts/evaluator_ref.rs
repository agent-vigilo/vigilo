//! Evaluator identifier parsing.
//!
//! All runtime and CLI entry points that accept evaluator references should use
//! this module to enforce the canonical `<namespace>/<name>:<version>` format.
//! Avoid accepting legacy or shorthand forms in new code so persisted refs,
//! profile bindings, and operator commands stay unambiguous.

use anyhow::Context as _;

use super::evaluator_publication::PublicationId;

/// An authored lookup. The namespace is a hint only when an exact pin is present.
/// Signing and guest identity always use the registry's bare reference.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct EvaluatorSelector {
    reference: String,
    pin: Option<PublicationId>,
}

impl EvaluatorSelector {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(
            value.len() <= MAX_REFERENCE_BYTES + 68,
            "evaluator selector exceeds limit"
        );
        let (reference, pin) = match value.split_once('@') {
            Some((reference, pin)) => (reference, Some(pin.parse()?)),
            None => (value, None),
        };
        validate_reference(reference)?;
        Ok(Self {
            reference: reference.into(),
            pin,
        })
    }

    pub fn reference(&self) -> &str {
        &self.reference
    }
    pub fn publication_id(&self) -> Option<PublicationId> {
        self.pin
    }
    pub(crate) fn matches(&self, signed: &str) -> bool {
        self.reference == signed
            || (self.pin.is_some()
                && self.reference.split_once('/').map(|(_, package)| package)
                    == signed.split_once('/').map(|(_, package)| package))
    }
}

impl std::fmt::Display for EvaluatorSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reference)?;
        if let Some(pin) = self.pin {
            write!(f, "@{pin}")?;
        }
        Ok(())
    }
}

pub(crate) fn authored<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let text = <String as serde::Deserialize>::deserialize(d)?;
    EvaluatorSelector::parse(&text).map_err(serde::de::Error::custom)?;
    Ok(text)
}

pub(crate) fn signed<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let text = <String as serde::Deserialize>::deserialize(d)?;
    validate_reference(&text).map_err(serde::de::Error::custom)?;
    Ok(text)
}

pub(crate) const MAX_REFERENCE_BYTES: usize = 4096;

pub(crate) fn valid_namespace(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

pub(crate) fn validate_identity(name: &str, version: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !name.is_empty()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "invalid evaluator package name"
    );
    cargo_metadata::semver::Version::parse(version).context("invalid evaluator package version")?;
    Ok(())
}

/// Validate exact signed text without trimming or accepting a selector suffix.
pub(crate) fn validate_reference(reference: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        reference.len() <= MAX_REFERENCE_BYTES,
        "evaluator identifier exceeds limit"
    );
    // Signed text must never pass through a whitespace-normalizing parser.
    let (namespace, package) = reference
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("missing evaluator namespace"))?;
    anyhow::ensure!(valid_namespace(namespace), "invalid evaluator namespace");
    let (name, version) = package
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("missing evaluator version"))?;
    validate_identity(name, version)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EvaluatorIdentity {
    pub(crate) namespace: String,
    pub(crate) name: String,
    pub(crate) version: String,
}

pub(crate) fn parse_fully_qualified_evaluator(input: &str) -> anyhow::Result<EvaluatorIdentity> {
    let (identity, version) = input
        .rsplit_once(':')
        .map(|(l, r)| (l.trim(), r.trim()))
        .ok_or_else(|| anyhow::anyhow!(
            "ambiguous evaluator identifier '{}'; use fully qualified '<namespace>/<name>:<version>'",
            input
        ))?;

    let (namespace, name) = identity
        .rsplit_once('/')
        .map(|(l, r)| (l.trim(), r.trim()))
        .ok_or_else(|| anyhow::anyhow!(
            "ambiguous evaluator identifier '{}'; use fully qualified '<namespace>/<name>:<version>'",
            input
        ))?;

    if namespace.is_empty() || name.is_empty() || version.is_empty() {
        anyhow::bail!(
            "ambiguous evaluator identifier '{}'; use fully qualified '<namespace>/<name>:<version>'",
            input
        );
    }

    Ok(EvaluatorIdentity {
        namespace: namespace.to_string(),
        name: name.to_string(),
        version: version.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::parse_fully_qualified_evaluator;

    #[test]
    fn parse_fully_qualified_evaluator_accepts_new_format() {
        let parsed = parse_fully_qualified_evaluator("vigilo/sentiment-basic-en:0.1.0").unwrap();
        assert_eq!(parsed.namespace, "vigilo");
        assert_eq!(parsed.name, "sentiment-basic-en");
        assert_eq!(parsed.version, "0.1.0");
    }

    #[test]
    fn parse_fully_qualified_evaluator_rejects_old_format() {
        let err = parse_fully_qualified_evaluator("vigilo:sentiment-basic-en@0.1.0").unwrap_err();
        assert!(
            err.to_string().contains("<namespace>/<name>:<version>"),
            "unexpected error message: {}",
            err
        );
    }
}
