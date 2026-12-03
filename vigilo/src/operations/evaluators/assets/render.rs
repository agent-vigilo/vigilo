//! Render a verified README at its versioned asset origin. Package validation
//! and rendering interpret destinations identically, without fetching links.

use std::collections::{
    HashMap,
    HashSet,
};

use pulldown_cmark::{
    Event,
    Tag,
    TagEnd,
    html,
};

use crate::evaluator_package::assets::{
    self,
    Destination,
};

pub(super) fn readme(bytes: &[u8], file_url: impl Fn(&str) -> String) -> anyhow::Result<Vec<u8>> {
    let mut events = Vec::new();
    let mut image_links = Vec::new();
    let mut heading = None;
    let mut heading_ids = HashSet::new();
    let mut duplicates = HashMap::new();
    for event in assets::readme_events(bytes)? {
        let event = match event {
            Event::Html(_) | Event::InlineHtml(_) => {
                anyhow::bail!("raw HTML is disabled in evaluator READMEs")
            }
            Event::Start(Tag::Link {
                link_type,
                dest_url,
                title,
                id,
            }) => {
                let (dest_url, _) = resolve(&dest_url, &file_url)?;
                Event::Start(Tag::Link {
                    link_type,
                    dest_url: dest_url.into(),
                    title,
                    id,
                })
            }
            Event::Start(Tag::Image {
                link_type,
                dest_url,
                title,
                id,
            }) => {
                let (dest_url, inline) = resolve(&dest_url, &file_url)?;
                image_links.push(!inline);
                let dest_url = dest_url.into();
                Event::Start(if inline {
                    Tag::Image {
                        link_type,
                        dest_url,
                        title,
                        id,
                    }
                } else {
                    Tag::Link {
                        link_type,
                        dest_url,
                        title,
                        id,
                    }
                })
            }
            Event::End(TagEnd::Image) if image_links.pop().unwrap_or(false) => {
                Event::End(TagEnd::Link)
            }
            Event::Start(Tag::Heading { .. }) => {
                heading = Some((events.len(), String::new()));
                event
            }
            Event::End(TagEnd::Heading(_)) => {
                if let Some((index, text)) = heading.take()
                    && let Event::Start(Tag::Heading { id, .. }) = &mut events[index]
                {
                    let base = slug(&text);
                    let mut anchor = base.clone();
                    while !heading_ids.insert(anchor.clone()) {
                        let next = duplicates.entry(base.clone()).or_insert(0u32);
                        *next += 1;
                        anchor = format!("{base}-{next}");
                    }
                    *id = Some(anchor.into());
                }
                event
            }
            Event::Text(ref text) | Event::Code(ref text) => {
                if let Some((_, heading)) = &mut heading {
                    heading.push_str(text);
                }
                event
            }
            event => event,
        };
        events.push(event);
    }
    let mut document = String::from(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
         <title>Evaluator README</title></head><body><main>\n",
    );
    html::push_html(&mut document, events.into_iter());
    document.push_str("</main></body></html>\n");
    Ok(document.into_bytes())
}

fn resolve(url: &str, file_url: impl Fn(&str) -> String) -> anyhow::Result<(String, bool)> {
    Ok(match assets::destination(url)? {
        Destination::Anchor => (url.into(), false),
        Destination::External(url) => (url.into(), false),
        Destination::Local { path, suffix } => {
            let inline = assets::asset_media_type(&path).is_ok_and(super::inline_image);
            (file_url(&path) + suffix, inline)
        }
    })
}

fn slug(text: &str) -> String {
    let id: String = text
        .chars()
        .filter_map(|ch| match ch {
            ch if ch.is_alphanumeric() || matches!(ch, '-' | '_') => Some(ch),
            ch if ch.is_whitespace() => Some('-'),
            _ => None,
        })
        .flat_map(char::to_lowercase)
        .collect();
    if id.is_empty() { "section".into() } else { id }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readme_rejects_active_content_and_unsafe_paths() {
        for source in [
            "<script>alert(1)</script>",
            "inline <img src=x onerror=alert(1)>",
            "[unsafe](javascript:alert(1))",
            "[unsafe](java&#x09;script:alert(1))",
            "![unsafe](data:image/png;base64,AA)",
            "[outside](//example.test/docs)",
            "[outside](./docs/%2e%2e/file.txt)",
            "[outside](docs%2ffile.txt)",
            "[invalid](docs/%zz.txt)",
        ] {
            assert!(
                readme(source.as_bytes(), str::to_owned).is_err(),
                "{source}"
            );
        }
    }

    #[test]
    fn readme_escapes_code_and_assigns_unique_heading_ids() {
        let document = readme(
            b"# First Section\n\n# First Section\n\n[return](#first-section)\n\n`<script>`",
            str::to_owned,
        )
        .unwrap();
        let html = String::from_utf8(document).unwrap();
        assert!(html.contains("id=\"first-section\""));
        assert!(html.contains("id=\"first-section-1\""));
        assert!(html.contains("href=\"#first-section\""));
        assert!(html.contains("&lt;script&gt;"));
    }
}
