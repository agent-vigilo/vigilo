//! Exercise the public guide as paired YAML configuration and HTTP examples.
//! Compare JSON structurally and other bodies byte for byte, allowing only the
//! generated multipart boundary to vary between attempts.

use serde_json::{
    Value,
    json,
};

use super::*;

fn blocks<'a>(guide: &'a str, opening: &'static str) -> impl Iterator<Item = &'a str> {
    guide
        .split(opening)
        .skip(1)
        .map(|tail| tail.split_once("\n```").unwrap().0)
}

fn check_wire(request: &str, example: &str, attempt: Uuid) {
    let (headers, body) = request.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("POST / HTTP/1.1\r\n"));
    assert_no_agent_trace(headers);
    assert!(!headers.contains("private"));
    for id in [execution().run_id, execution().execution_id, attempt] {
        assert!(!headers.contains(&id.to_string()));
    }
    let (content_type, expected) = example.split_once("\n\n").unwrap();
    let media = content_type.strip_prefix("Content-Type: ").unwrap();
    let actual = headers
        .lines()
        .find_map(|h| h.strip_prefix("content-type: "))
        .unwrap();
    if let Some(prefix) = media.strip_suffix("BOUNDARY") {
        let boundary = actual.strip_prefix(prefix).unwrap();
        assert!(!boundary.is_empty());
        assert_eq!(
            body,
            format!(
                "{}\r\n",
                expected.replace("BOUNDARY", boundary).replace('\n', "\r\n")
            )
        );
    } else {
        assert_eq!(actual, media);
        if media == "application/json" {
            assert_eq!(
                serde_json::from_str::<Value>(body).unwrap(),
                serde_json::from_str::<Value>(expected).unwrap()
            );
        } else {
            assert_eq!(body.as_bytes(), expected.as_bytes());
        }
    }
}

#[tokio::test]
async fn documented_requests_match_the_wire_across_attempts() {
    let guide = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../web/docs/guides/agent-http.mdx"),
    )
    .unwrap()
    .replace("\r\n", "\n");
    let mut yaml = blocks(&guide, "```yaml\n");
    let mut data: Value = serde_yaml::from_str(yaml.next().unwrap()).unwrap();
    data["context"]["unselected"] = json!("private");
    let mut probe = case();
    probe.input = data["input"].take();
    probe.context = Some(data["context"].take());
    probe.expected = Some(json!({"answer":"private"}));
    probe.tags.push("private".into());
    probe.metadata.insert("private".into(), json!(true));
    let examples = blocks(&guide, "```http\n").collect::<Vec<_>>();
    assert_eq!(examples.len(), 5);
    for example in examples {
        let settings: Value = serde_yaml::from_str(yaml.next().unwrap()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mut config = serde_json::to_value(profile(&url)).unwrap();
        config["harness"]
            .as_object_mut()
            .unwrap()
            .extend(settings.as_object().unwrap().clone());
        let p: RunProfile = serde_json::from_value(config).unwrap();
        p.harness.validate(false).unwrap();
        let client = client();
        let credentials = Provider::default();
        for attempt in [Uuid::from_u128(2), Uuid::from_u128(3)] {
            let first = attempt == execution().attempt_id;
            let receive = async {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_request(&mut socket).await.unwrap();
                let status = if first { 503 } else { 200 };
                let body = r#"{"result":{"text":"Oui"},"choices":[{"message":{"content":"Oui"}}]}"#;
                let response = format!(
                    "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: application/json\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                request
            };
            let send = agent_client::invoke(
                agent_client::Services {
                    assets: None,
                    client: &client,
                    destination: None,
                    limits: Limits::default(),
                    credentials: &credentials,
                    resources: None,
                },
                Uuid::nil(),
                execution().execution_id,
                attempt,
                &p,
                &probe,
            );
            let (result, request) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(send, receive)
            })
            .await
            .unwrap();
            check_wire(&request, example, attempt);
            if first {
                let error = result.unwrap_err();
                let failure = error
                    .downcast_ref::<agent_client::failure::Failure>()
                    .unwrap();
                assert!(failure.retryable);
                assert_eq!(failure.invocation.as_ref().unwrap().attempt_id, attempt);
            } else {
                let invocation = result.unwrap();
                assert_eq!(invocation.diagnostics.attempt_id, attempt);
                let original = invocation.output.captured_body.unwrap();
                if p.harness.response().is_some() {
                    let mapped = vigilo::response_mapping::map_response(
                        &original,
                        p.harness.configuration(),
                        Default::default(),
                    )
                    .unwrap();
                    let vigilo::response::OutputItem::Message { content, .. } =
                        &mapped.items.unwrap()[0]
                    else {
                        panic!()
                    };
                    assert!(
                        matches!(&content[0].source,vigilo::response_mapping::MappedSource::InlineText{text} if text=="Oui")
                    );
                }
            }
        }
    }
    assert!(yaml.next().is_none());
}
