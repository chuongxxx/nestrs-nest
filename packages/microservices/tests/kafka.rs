#![cfg(feature = "kafka")]

use nest_microservices::{
    ClientKafka, ClientProxy, KafkaOptions, RpcResult, Server, ServerKafka, Transport,
};
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a Kafka broker at NEST_TEST_KAFKA_BROKERS"]
async fn kafka_publishes_replies_and_preserves_headers() {
    let options = KafkaOptions {
        brokers: std::env::var("NEST_TEST_KAFKA_BROKERS").unwrap(),
        groupId: uuid::Uuid::new_v4().simple().to_string(),
        timeout: Duration::from_secs(20),
        ..KafkaOptions::default()
    };
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &options.brokers)
        .create()
        .unwrap();
    let request = format!("sum-{}", options.groupId);
    let reply = format!("{request}.reply");
    let event = format!("event-{}", options.groupId);
    let topics = [
        NewTopic::new(&request, 1, TopicReplication::Fixed(1)),
        NewTopic::new(&reply, 1, TopicReplication::Fixed(1)),
        NewTopic::new(&event, 1, TopicReplication::Fixed(1)),
    ];
    for topic in admin
        .create_topics(
            &topics,
            &AdminOptions::new().request_timeout(Some(Duration::from_secs(8))),
        )
        .await
        .unwrap()
    {
        topic.unwrap();
    }
    let server = Arc::new(Server::default());
    server.addHandler(request.as_str(), false, |value, context| async move {
        assert_eq!(context.transport, Transport::KAFKA);
        Ok(RpcResult::Value(value))
    });
    let (events, mut received) = mpsc::channel(1);
    server.addHandler(event.as_str(), true, move |value, context| {
        let events = events.clone();
        async move {
            events.send((value, context.metadata)).await.unwrap();
            Ok(RpcResult::Empty)
        }
    });
    let transport = ServerKafka::new(server, options.clone());
    transport.listen().await.unwrap();
    let client = ClientKafka::new(options).unwrap();
    let (first, second) = tokio::join!(
        client.send(json!(request), json!({"unicode":"chào"})),
        client.send(json!(request), json!(null))
    );
    assert_eq!(first.unwrap(), json!({"unicode":"chào"}));
    assert_eq!(second.unwrap(), json!(null));
    client
        .emit(
            json!(event),
            json!({"key":"event","value":17,"partition":0,"headers":{"kind":"sample"}}),
            [("trace".into(), "abc".into())].into(),
        )
        .await
        .unwrap();
    let (event, metadata) = timeout(Duration::from_secs(5), received.recv())
        .await
        .unwrap()
        .unwrap();
    // The upstream parser leaves scalar payloads as text.
    assert_eq!(event, json!("17"));
    assert_eq!(metadata.get("kind").unwrap(), "sample");
    assert_eq!(metadata.get("trace").unwrap(), "abc");
    client.close().await.unwrap();
    transport.close().await.unwrap();
}

#[test]
fn kafka_codec_keeps_scalar_text_and_distinguishes_application_objects() {
    use nest_microservices::{KafkaParser, KafkaRequestSerializer};
    use rdkafka::message::Headers;
    for text in ["123", "true", "null", "{bad", " [1]"] {
        assert_eq!(KafkaParser::decode(Some(text.as_bytes())), json!(text));
    }
    assert_eq!(KafkaParser::decode(Some(b"[1]")), json!([1]));
    assert_eq!(KafkaParser::decode(Some(&[0, 255])), json!([0, 255]));
    let raw = json!({"value":1,"user":2});
    let packet = KafkaRequestSerializer::serialize(raw.clone(), Default::default(), 100).unwrap();
    assert_eq!(KafkaParser::decode(packet.value.as_deref()), raw);
    let packet = KafkaRequestSerializer::serialize(
        json!({"key":"k","headers":{"kind":["a","b"]},"value":"v"}),
        Default::default(),
        100,
    )
    .unwrap();
    assert_eq!(packet.headers.count(), 2);
    assert_eq!(packet.key.as_deref(), Some(b"k".as_slice()));
    assert!(
        KafkaRequestSerializer::serialize(
            json!({"value":"a","headers":{"x":vec![0;10001]}}),
            Default::default(),
            65536
        )
        .is_err()
    );
}
