//! Harness payload contracts shared by authoring, validation and workers.
//! The request can select only authorized case fields. Response settings compile
//! to the versioned evidence contract so live scoring and replay use one engine.
use anyhow::{
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::selector::{
    Fields,
    Segment,
    Selector,
};
use crate::response::*;

/// A present null must never silently select the default body.
pub(super) fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeAdapter {
    Native,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ChatAdapter {
    #[serde(rename = "openai_compatible_chat_completions")]
    Chat,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "valid harness.request settings for the selected encoding or adapter"
)]
pub enum Request {
    Native {
        adapter: NativeAdapter,
    },
    Chat(Box<Chat>),
    Generic {
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        media_type: Option<String>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        source: Option<Selector>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        mapping: Option<Fields>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chat {
    pub adapter: ChatAdapter,
    pub model: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub media_type: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub source: Option<Selector>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub messages: Option<Selector>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub system_prompt: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub temperature: Option<f64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub top_p: Option<f64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub min_p: Option<f64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_tokens: Option<u32>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub stop: Option<Stop>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub seed: Option<i64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub response_format: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub presence_penalty: Option<f64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub frequency_penalty: Option<f64>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub repeat_penalty: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Stop {
    One(String),
    Many(Vec<String>),
}

impl Chat {
    /// Select one prompt or one ordered conversation. The selected data never
    /// determines which protocol shape to send.
    pub fn selection(&self) -> Result<&Selector> {
        match (&self.source, &self.messages) {
            (Some(path), None) | (None, Some(path)) => Ok(path),
            _ => {
                anyhow::bail!("harness.request requires exactly one of source or messages for chat")
            }
        }
    }
}

impl Selector {
    /// Only a whole named asset can supply bytes. Descriptors are never selectable.
    pub fn asset(&self) -> Option<(&str, &str)> {
        match self.segments() {
            [Segment::Key(root), Segment::Key(role), Segment::Key(name)]
                if root == "assets"
                    && matches!(role.as_str(), "input" | "context")
                    && crate::contracts::case_storage::assets::valid_name(name) =>
            {
                Some((role, name))
            }
            _ => None,
        }
    }
}

impl Request {
    /// Enumerate file selections in wire order, including repeated parts.
    pub fn assets(&self) -> impl Iterator<Item = (&str, &str)> {
        let (source, mapping) = match self {
            Self::Generic {
                source, mapping, ..
            } => (source.as_ref(), mapping.as_ref()),
            _ => (None, None),
        };
        source
            .into_iter()
            .chain(
                mapping
                    .into_iter()
                    .flat_map(|fields| fields.iter().map(|(_, s)| s)),
            )
            .filter_map(Selector::asset)
    }

    pub fn validate(&self, forward: bool, forward_assets: bool) -> Result<()> {
        let mut uses_context_assets = false;
        let mut uses_context = false;
        let mut check = |selector: &Selector, files: bool| -> Result<()> {
            match selector.segments().first() {
                Some(Segment::Key(k)) if k == "input" => Ok(()),
                Some(Segment::Key(k)) if k == "context" && forward => {
                    uses_context = true;
                    Ok(())
                }
                Some(Segment::Key(k)) if k == "assets" => {
                    let (role, _) = selector.asset().ok_or_else(|| {
                        anyhow::anyhow!("harness.request requires a named input or context asset")
                    })?;
                    ensure!(
                        files,
                        "harness.request requires raw or multipart delivery for assets"
                    );
                    if role == "context" {
                        ensure!(
                            forward_assets,
                            "context assets require forward_context_assets"
                        );
                        uses_context_assets = true;
                    }
                    Ok(())
                }
                _ => anyhow::bail!(
                    "harness.request source is unauthorized (context requires forward_case_context)"
                ),
            }
        };
        match self {
            Self::Native { .. } => return Ok(()),
            Self::Chat(chat) => {
                ensure!(
                    !chat.model.trim().is_empty(),
                    "harness.request.model is required"
                );
                ensure!(
                    chat.media_type
                        .as_deref()
                        .is_none_or(|m| m == "application/json"),
                    "harness.request.media_type must be application/json for chat"
                );
                check(chat.selection()?, false)?;
                ensure!(
                    chat.max_tokens != Some(0),
                    "harness.request.max_tokens must be positive"
                );
                for (name, number) in [
                    ("temperature", chat.temperature),
                    ("top_p", chat.top_p),
                    ("min_p", chat.min_p),
                    ("presence_penalty", chat.presence_penalty),
                    ("frequency_penalty", chat.frequency_penalty),
                    ("repeat_penalty", chat.repeat_penalty),
                ] {
                    ensure!(
                        number.is_none_or(f64::is_finite),
                        "harness.request.{name} must be finite"
                    );
                }
            }
            Self::Generic {
                media_type,
                source,
                mapping,
            } => {
                ensure!(
                    source.is_none() || mapping.is_none(),
                    "harness.request.source conflicts with mapping"
                );
                let media = media_type.as_deref().unwrap_or("application/json");
                let raw = source.as_ref().is_some_and(|s| s.asset().is_some());
                if let Some(source) = source {
                    check(source, raw)?;
                }
                if let Some(fields) = mapping {
                    for (_, source) in fields.iter() {
                        check(source, media == "multipart/form-data")?
                    }
                }
                match media {
                    _ if raw => ensure!(
                        media_type.is_some()
                            && valid_media_type(media)
                            && !media.to_ascii_lowercase().starts_with("multipart/")
                            && !media.eq_ignore_ascii_case("application/x-www-form-urlencoded"),
                        "raw assets require an explicit concrete harness.request.media_type"
                    ),
                    "application/json" => {
                        if let Some(fields) = mapping {
                            fields
                                .validate_object()
                                .map_err(|e| anyhow::anyhow!("harness.request.mapping {e}"))?;
                        }
                    }
                    "text/plain" => ensure!(
                        mapping.is_none(),
                        "harness.request.mapping is invalid for text/plain"
                    ),
                    "application/x-www-form-urlencoded" | "multipart/form-data" => {
                        let fields = mapping.as_ref().ok_or_else(|| {
                            anyhow::anyhow!("harness.request.mapping is required for forms")
                        })?;
                        if media_type.as_deref() == Some("multipart/form-data") {
                            ensure!(
                                fields.iter().all(|(key, _)| key
                                    .bytes()
                                    .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\\'))),
                                "harness.request.mapping contains an unsafe multipart name"
                            );
                        }
                    }
                    _ => anyhow::bail!("unsupported harness.request.media_type"),
                }
            }
        }
        ensure!(
            !forward_assets || uses_context_assets,
            "forward_context_assets requires explicit context asset selection"
        );
        ensure!(
            !forward || uses_context,
            "forward_case_context requires explicit context selection"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Settings")]
pub struct Response {
    #[serde(flatten)]
    settings: Settings,
    #[serde(skip)]
    configuration: ResponseConfiguration,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    capture: Option<Capture>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    media_type: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    source: Option<Selector>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    mapping: Option<Fields>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    items: Option<Vec<Item>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    status: Option<ValueMapping<CompletionStatus>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    stop_reason: Option<ValueMapping<StopCategory>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Item {
    Message {
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        each: Option<Selector>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        source: Option<Selector>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        id: Option<Selection>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        role: Option<StringMapping>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        content: Option<Vec<ContentMapping>>,
    },
    ToolCall {
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        each: Option<Selector>,
        mapping: Call,
    },
    ToolResult {
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        each: Option<Selector>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        call_id: Option<Selection>,
        content: Vec<ContentMapping>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        is_error: Option<Selection>,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    id: Option<Field>,
    name: Name,
    arguments: Arguments,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
enum Field {
    Path(Selector),
    Explicit(Selection),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
enum Name {
    Path(Selector),
    Explicit(StringMapping),
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
enum Arguments {
    Path(Selector),
    Explicit(ContentMapping),
}

fn required(source: Selector) -> Selection {
    Selection {
        source,
        required: true,
    }
}
impl Item {
    fn compile(self) -> Result<ItemMapping, String> {
        let (each, item) = match self {
            Self::Message {
                each,
                source,
                id,
                role,
                content,
            } => {
                let item = match (source, content) {
                    (Some(source), None) => ItemTemplate::Selected { source, id, role },
                    (None, Some(content)) => ItemTemplate::Message { id, role, content },
                    _ => {
                        return Err("harness.response.items message needs source or content".into());
                    }
                };
                (each, item)
            }
            Self::ToolCall { each, mapping } => (
                each,
                ItemTemplate::ToolCall {
                    call_id: mapping.id.map(|field| match field {
                        Field::Path(path) => required(path),
                        Field::Explicit(s) => s,
                    }),
                    name: match mapping.name {
                        Name::Path(path) => StringMapping::Field {
                            selection: required(path),
                        },
                        Name::Explicit(s) => s,
                    },
                    arguments: match mapping.arguments {
                        Arguments::Path(path) => ContentMapping {
                            media_type: "application/json".into(),
                            source: ContentMappingSource::JsonValue {
                                selection: required(path),
                            },
                        },
                        Arguments::Explicit(c) => c,
                    },
                },
            ),
            Self::ToolResult {
                each,
                call_id,
                content,
                is_error,
            } => (
                each,
                ItemTemplate::ToolResult {
                    call_id,
                    content,
                    is_error,
                },
            ),
        };
        Ok(match each {
            Some(path) => ItemMapping::Each {
                source: required(path),
                item,
            },
            None => ItemMapping::Single { item },
        })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Capture {
    Buffered,
    Streamed,
}

impl TryFrom<Settings> for Response {
    type Error = String;
    fn try_from(settings: Settings) -> Result<Self, String> {
        let items = match (&settings.source, &settings.mapping, &settings.items) {
            (None, None, None) => None,
            (Some(source), None, None) => Some(vec![ItemMapping::Single {
                item: ItemTemplate::Selected {
                    source: source.clone(),
                    id: None,
                    role: None,
                },
            }]),
            (None, Some(fields), None) => Some(vec![ItemMapping::Single {
                item: ItemTemplate::Projected {
                    fields: fields.clone(),
                },
            }]),
            (None, None, Some(items)) if (1..=128).contains(&items.len()) => Some(
                items
                    .iter()
                    .cloned()
                    .map(Item::compile)
                    .collect::<Result<_, _>>()?,
            ),
            _ => {
                return Err(
                    "harness.response accepts one source, mapping or items (1..=128)".into(),
                );
            }
        };
        if let Some(media) = &settings.media_type {
            if !valid_media_type(media) {
                return Err("invalid harness.response.media_type".into());
            }
            if items.is_some() && !is_json(media) {
                return Err("harness.response selections require JSON".into());
            }
        }
        if settings.capture == Some(Capture::Streamed)
            && (settings.media_type.is_none() || items.is_some())
        {
            return Err(
                "streamed capture requires harness.response.media_type and a raw body".into(),
            );
        }
        let interpretation = if let Some(items) = items {
            let mapping = JsonMapping {
                items,
                status: settings.status.clone(),
                stop_reason: settings.stop_reason.clone(),
            };
            mapping.validate()?;
            Interpretation::Json { mapping }
        } else {
            if settings.status.is_some() || settings.stop_reason.is_some() {
                return Err("harness.response metadata requires a JSON selection".into());
            }
            Interpretation::Raw {}
        };
        Ok(Self {
            settings,
            configuration: ResponseConfiguration {
                schema_version: ConfigurationVersion::V1,
                interpretation,
            },
        })
    }
}

fn is_json(media: &str) -> bool {
    media.eq_ignore_ascii_case("application/json") || media.to_ascii_lowercase().ends_with("+json")
}
impl Response {
    pub fn configuration(&self) -> &ResponseConfiguration {
        &self.configuration
    }
    pub fn media_type(&self) -> Option<&str> {
        self.settings.media_type.as_deref()
    }
    pub(super) fn streamed_media(&self) -> Option<&str> {
        self.media_type()
            .filter(|_| self.settings.capture == Some(Capture::Streamed))
    }
    /// Match the successful evidence, after decoding any native envelope.
    pub fn accepts(&self, actual: Option<&str>) -> bool {
        let Some(expected) = self.media_type() else {
            return true;
        };
        matches_media_type(expected, actual)
    }
}

/// Match a concrete profile type against the successful HTTP or native evidence.
pub fn matches_media_type(expected: &str, actual: Option<&str>) -> bool {
    let Some(actual) = actual else { return false };
    let mut fields = actual.split(';');
    if !fields
        .next()
        .unwrap_or_default()
        .trim()
        .eq_ignore_ascii_case(expected)
    {
        return false;
    }
    let Some(parameter) = fields.next() else {
        return true;
    };
    let Some((key, value)) = parameter.split_once('=') else {
        return false;
    };
    fields.next().is_none()
        && (is_json(expected) || expected.to_ascii_lowercase().starts_with("text/"))
        && key.trim().eq_ignore_ascii_case("charset")
        && ["utf-8", "\"utf-8\""]
            .iter()
            .any(|s| value.trim().eq_ignore_ascii_case(s))
}
