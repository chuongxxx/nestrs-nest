use crate::{
    adapters::HttpValue,
    router::sse_stream::{MessageEvent, SseStream},
};
#[test]
fn multiline_and_comment_id_generation() {
    let mut stream = SseStream::new();
    let comment = MessageEvent {
        comment: Some("heartbeat\r\nalive".into()),
        ..Default::default()
    };
    assert_eq!(
        stream.writeMessage(&comment).unwrap(),
        ": heartbeat\n: alive\n\n"
    );
    let event = MessageEvent {
        r#type: Some("new\nid: evil".into()),
        retry: Some(0),
        data: Some(HttpValue::from("hello\rworld")),
        ..Default::default()
    };
    assert_eq!(
        stream.writeMessage(&event).unwrap(),
        "event: newid: evil\nid: 1\nretry: 0\ndata: hello\ndata: world\n\n"
    );
    assert!(event.id.is_none());
    assert!(stream.writeMessage(&event).unwrap().contains("id: 2\n"));
}

#[test]
fn event_bytes_match_upstream_including_comments_and_explicit_ids() {
    use crate::{injector::instance_wrapper::Instance, router::sse_stream::ResultEventSource};
    let cases: Vec<(serde_json::Value, String)> =
        serde_json::from_str(include_str!("events-v12.6.3.json")).unwrap();
    let mut stream = SseStream::new();
    for (value, expected) in cases {
        let value: Instance = std::sync::Arc::new(value);
        let event = ResultEventSource::toMessage(&value).unwrap();
        assert_eq!(stream.writeMessage(&event).unwrap(), expected);
    }
}
