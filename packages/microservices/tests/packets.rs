use nest_microservices::{
    IncomingRequestDeserializer as Request, IncomingResponseDeserializer as Response,
};
use serde_json::json;

#[test]
fn channel_envelopes_preserve_explicit_null_and_raw_text() {
    for raw in [json!({"pattern":null}), json!({"data":null})] {
        assert_eq!(Request::deserialize(raw.clone(), Some("x")), raw);
    }
    assert_eq!(Request::deserialize(json!(1), None), json!({}));
    let packet = Request::fromChannel(b"plain", "topic").unwrap();
    assert_eq!(packet.pattern, "topic");
    assert_eq!(packet.data, "plain");
    let packet = Request::fromChannel(br#"{"data":42,"id":"a"}"#, "topic").unwrap();
    assert_eq!(packet.data, 42);
    assert_eq!(packet.id.as_deref(), Some("a"));
}
#[test]
fn foreign_response_preserves_business_fields() {
    let foreign = json!({"response":1,"id":"abc","err":"business","other":true});
    let packet = Response::fromBytes(&serde_json::to_vec(&foreign).unwrap()).unwrap();
    assert_eq!(packet.id, "abc");
    assert_eq!(packet.response, Some(foreign));
    assert!(packet.isDisposed);
    assert!(packet.err.is_none());
    for raw in [json!({}), json!(null), json!([]), json!("x"), json!(false)] {
        let mapped = Response::deserialize(raw.clone());
        assert_eq!(mapped["response"], raw);
        assert_eq!(mapped["isDisposed"], true);
    }
    let native = json!({"id":"a","status":"error","err":null,"response":null,"isDisposed":false});
    assert_eq!(Response::deserialize(native.clone()), native);
}

#[test]
fn native_metadata_excludes_repeated_or_non_text_values() {
    use nest_microservices::{hasPacketMetadata, toPacketMetadata};
    let metadata = toPacketMetadata([
        ("text", Some("a")),
        ("binary", None),
        ("repeat", Some("x")),
        ("repeat", Some("y")),
        ("repeat", Some("z")),
    ]);
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata["text"], "a");
    assert!(hasPacketMetadata(Some(&metadata)));
    assert!(!hasPacketMetadata(None));
}
