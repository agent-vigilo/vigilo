//! Encode ordinary Direct Probe bodies before credential lookup or network I/O.
//! Selection borrows only the authorized case roots. Every encoder charges the
//! wire bytes, including escaping and multipart headers, against one ceiling.
use serde::{
    Serialize,
    Serializer,
    ser::{
        SerializeMap,
        SerializeSeq,
    },
};
use serde_json::Value;
use vigilo::invocation::{
    payload::{
        Chat,
        Request,
    },
    selector::{
        Segment,
        Selector,
    },
};

use super::{
    Failure,
    Kind,
    TestCase,
    limits,
};

fn configuration(reason: &str) -> Failure {
    Failure::terminal(Kind::Configuration, format!("harness.request.{reason}"))
}
fn limit(error: impl std::fmt::Display) -> Failure {
    Failure::terminal(Kind::BodyLimit, error.to_string())
}

fn select<'a>(
    case: &'a TestCase,
    source: &Selector,
    forward: bool,
) -> Result<&'a Value, &'static str> {
    let (root, segments) = source.segments().split_first().ok_or("source is empty")?;
    let value = match root {
        Segment::Key(key) if key == "input" => &case.input,
        Segment::Key(key) if key == "context" && forward => {
            case.context.as_ref().ok_or("source context is missing")?
        }
        _ => return Err("source is unauthorized"),
    };
    Selector::lookup(value, segments)
        .map_err(|_| "source has an incompatible type")?
        .ok_or("source is missing")
}

pub(super) fn encode(
    request: Option<&Request>,
    case: &TestCase,
    forward: bool,
    max: u64,
) -> Result<(String, Vec<u8>), Failure> {
    let json_type = "application/json";
    let Some(request) = request else {
        return Ok((
            json_type.into(),
            limits::serialize(&case.input, max).map_err(limit)?,
        ));
    };
    let (media, source, mapping) = match request {
        Request::Chat(chat) => {
            let path = chat
                .selection()
                .map_err(|e| Failure::terminal(Kind::Configuration, e))?;
            let selected = select(case, path, forward).map_err(|e| {
                if chat.messages.is_some() {
                    configuration(&format!("messages {e}"))
                } else {
                    configuration(e)
                }
            })?;
            let body = ChatBody::new(chat, selected)?;
            return Ok((
                json_type.into(),
                limits::serialize(&body, max).map_err(limit)?,
            ));
        }
        Request::Native { .. } => return Err(configuration("adapter requires native submission")),
        Request::Generic {
            media_type,
            source,
            mapping,
        } => (media_type.as_deref().unwrap_or(json_type), source, mapping),
    };
    let resolve = |path: &Selector| select(case, path, forward);
    let mut output = limits::Body::new(max);
    let mut content_type = media.to_owned();
    match (media, mapping) {
        ("application/json", Some(fields)) => {
            let projection = fields.project(
                configuration("mapping contains invalid destinations"),
                |i, path| {
                    resolve(path).map_err(|e| configuration(&format!("mapping field {i} {e}")))
                },
            )?;
            serde_json::to_writer(&mut output, &projection).map_err(limit)?;
        }
        ("application/json" | "text/plain", None) => {
            let selected = source
                .as_ref()
                .map(resolve)
                .transpose()
                .map_err(configuration)?
                .unwrap_or(&case.input);
            if media == "text/plain" {
                let text = selected
                    .as_str()
                    .ok_or_else(|| configuration("source requires a string for text/plain"))?;
                output.append(text.as_bytes()).map_err(limit)?;
            } else {
                serde_json::to_writer(&mut output, selected).map_err(limit)?
            }
        }
        ("application/x-www-form-urlencoded" | "multipart/form-data", Some(fields)) => {
            let boundary = (media == "multipart/form-data")
                .then(|| format!("{:032x}", rand::random::<u128>()));
            for (i, (key, path)) in fields.iter().enumerate() {
                let value = resolve(path)
                    .map_err(|e| configuration(&format!("mapping field {i} {e}")))?
                    .as_str()
                    .ok_or_else(|| {
                        configuration(&format!("mapping field {i} requires a string"))
                    })?;
                if let Some(boundary) = &boundary {
                    output.append(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\nContent-Type: text/plain\r\n\r\n").as_bytes()).map_err(limit)?;
                    output.append(value.as_bytes()).map_err(limit)?;
                    output.append(b"\r\n").map_err(limit)?;
                } else {
                    if i > 0 {
                        output.append(b"&").map_err(limit)?;
                    }
                    form_component(&mut output, key)?;
                    output.append(b"=").map_err(limit)?;
                    form_component(&mut output, value)?;
                }
            }
            if let Some(boundary) = boundary {
                output
                    .append(format!("--{boundary}--\r\n").as_bytes())
                    .map_err(limit)?;
                content_type = format!("{media}; boundary={boundary}");
            }
        }
        _ => return Err(configuration("media_type is incompatible with selection")),
    }
    Ok((content_type, output.finish()))
}

fn form_component(output: &mut limits::Body, value: &str) -> Result<(), Failure> {
    for piece in url::form_urlencoded::byte_serialize(value.as_bytes()) {
        output.append(piece.as_bytes()).map_err(limit)?;
    }
    Ok(())
}

/// Borrow the selected conversation and provider options until serialization.
/// The only allocation proportional to the outbound payload is the bounded body.
struct ChatBody<'a> {
    chat: &'a Chat,
    messages: Messages<'a>,
}

struct Messages<'a> {
    system: Option<&'a str>,
    input: ChatInput<'a>,
}

enum ChatInput<'a> {
    Prompt(&'a str),
    History(&'a [Value]),
}

impl<'a> ChatBody<'a> {
    fn new(chat: &'a Chat, value: &'a Value) -> Result<Self, Failure> {
        let input = if chat.messages.is_some() {
            let history = value
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| configuration("messages requires a nonempty array"))?;
            for (index, item) in history.iter().enumerate() {
                // Only exact text pairs may be forwarded. Dropping other fields
                // could change the task, and forwarding them could expose metadata.
                if !item.as_object().is_some_and(|v| v.len() == 2)
                    || !matches!(
                        item.get("role").and_then(Value::as_str),
                        Some("system" | "developer" | "user" | "assistant")
                    )
                    || !item.get("content").is_some_and(Value::is_string)
                {
                    return Err(configuration(&format!(
                        "messages[{index}] requires a supported role and string content only"
                    )));
                }
            }
            ChatInput::History(history)
        } else {
            ChatInput::Prompt(
                value
                    .as_str()
                    .ok_or_else(|| configuration("source requires a chat string"))?,
            )
        };
        Ok(Self {
            chat,
            messages: Messages {
                system: chat.system_prompt.as_deref(),
                input,
            },
        })
    }
}

impl Serialize for Messages<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Message<'a> {
            role: &'static str,
            content: &'a str,
        }
        let mut seq = serializer.serialize_seq(None)?;
        if let Some(content) = self.system {
            seq.serialize_element(&Message {
                role: "system",
                content,
            })?;
        }
        match self.input {
            ChatInput::Prompt(content) => seq.serialize_element(&Message {
                role: "user",
                content,
            })?,
            ChatInput::History(history) => {
                for message in history {
                    seq.serialize_element(message)?;
                }
            }
        }
        seq.end()
    }
}

impl Serialize for ChatBody<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut body = serializer.serialize_map(None)?;
        body.serialize_entry("model", &self.chat.model)?;
        body.serialize_entry("messages", &self.messages)?;
        body.serialize_entry("stream", &false)?;
        macro_rules! options {
            ($($field:ident),*) => {
                $(if let Some(value)=&self.chat.$field {
                    body.serialize_entry(stringify!($field),value)?;
                })*
            };
        }
        options!(
            temperature,
            top_p,
            min_p,
            max_tokens,
            stop,
            seed,
            response_format,
            presence_penalty,
            frequency_penalty,
            repeat_penalty
        );
        body.end()
    }
}
