#![cfg(feature = "kafka")]

use nest_microservices::{
    ClientKafka, ClientProxy, KafkaOptions, RpcResult, Server, ServerKafka, Transport,
};
use rdkafka::{
    ClientConfig,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::Consumer,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a Kafka broker at NEST_TEST_KAFKA_BROKERS"]
async fn kafka_publishes_replies_and_preserves_headers() {
    let mut options = KafkaOptions {
        brokers: std::env::var("NEST_TEST_KAFKA_BROKERS").unwrap(),
        groupId: uuid::Uuid::new_v4().simple().to_string(),
        timeout: Duration::from_secs(20),
        ..KafkaOptions::default()
    };

    if let Ok(ca) = std::env::var("NEST_TEST_KAFKA_CA") {
        options.properties.extend([
            ("security.protocol".into(), "SASL_SSL".into()),
            ("ssl.ca.location".into(), ca),
            (
                "sasl.mechanism".into(),
                std::env::var("NEST_TEST_KAFKA_MECHANISM").unwrap_or_else(|_| "PLAIN".into()),
            ),
            (
                "sasl.username".into(),
                std::env::var("NEST_TEST_KAFKA_USER").unwrap(),
            ),
            (
                "sasl.password".into(),
                std::env::var("NEST_TEST_KAFKA_PASSWORD").unwrap(),
            ),
        ]);
    }
    let mut admin_config = ClientConfig::new();
    admin_config.set("bootstrap.servers", &options.brokers);
    for (key, value) in &options.properties {
        admin_config.set(key, value);
    }
    let admin: AdminClient<DefaultClientContext> = admin_config.create().unwrap();
    let request = format!("sum-{}", options.groupId);
    let reply = format!("{request}.reply");
    let event = format!("event-{}", options.groupId);
    let failover = std::env::var_os("NEST_TEST_KAFKA_FAILOVER_SIGNAL");
    let client_group = format!("{}-client", options.groupId);
    let topics = [
        NewTopic::new(
            &request,
            1,
            if failover.is_some() {
                TopicReplication::Variable(&[&[3, 1, 2]])
            } else {
                TopicReplication::Fixed(1)
            },
        ),
        NewTopic::new(
            &reply,
            2,
            TopicReplication::Fixed(if failover.is_some() { 3 } else { 1 }),
        ),
        NewTopic::new(
            &event,
            1,
            TopicReplication::Fixed(if failover.is_some() { 3 } else { 1 }),
        ),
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
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = attempts.clone();
    server.addHandler(request.as_str(), false, move |value, context| {
        let seen = seen.clone();
        async move {
            if value == "long" {
                return Ok(RpcResult::Stream(Box::pin(futures_util::stream::iter(
                    (0..160).map(|n| Ok(json!(n))),
                ))));
            }
            if value == "retry" && seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                return Err(nest_microservices::KafkaRetriableException::new("again").into());
            }
            assert_eq!(context.transport, Transport::KAFKA);
            let kafka = context.kafka().unwrap();
            assert_eq!(*kafka.getPartition(), 0);
            assert_eq!(kafka.getTopic(), &context.pattern);
            (kafka.getHeartbeat())().unwrap();
            Ok(RpcResult::Value(value))
        }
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
    transport.on(
        "error",
        Arc::new(|err| eprintln!("Kafka server event {err}")),
    );
    transport.listen().await.unwrap();
    let peer = ClientKafka::new(options.clone()).unwrap();
    let client = ClientKafka::new(options).unwrap();
    client
        .on(
            "error",
            Arc::new(|err| eprintln!("Kafka client event {err}")),
        )
        .unwrap();
    client.subscribeToResponseOf(json!(request));
    let (first, second) = tokio::join!(
        client.send(json!(request), json!({"unicode":"chào"})),
        client.send(json!(request), json!(null))
    );
    assert_eq!(first.unwrap(), json!({"unicode":"chào"}));
    assert_eq!(second.unwrap(), json!(null));
    assert_eq!(
        client.send(json!(request), json!("retry")).await.unwrap(),
        "retry"
    );
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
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
    let states = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let changes = states.clone();
    peer.status(Arc::new(move |s| changes.lock().unwrap().push(s.into())))
        .unwrap();
    peer.subscribeToResponseOf(json!(request));
    peer.connect().await.unwrap();
    timeout(Duration::from_secs(12), async {
        loop {
            if let (Some(a), Some(b)) = (
                client.getConsumerAssignments().get(&reply),
                peer.getConsumerAssignments().get(&reply),
            ) {
                if a != b {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let (a, b) = tokio::join!(
        client.send(json!(request), json!("left")),
        peer.send(json!(request), json!("right"))
    );
    assert_eq!(a.unwrap(), "left");
    assert_eq!(b.unwrap(), "right");

    use futures_util::StreamExt;
    use nest_microservices::ClientKafkaProxy;
    let mut offsets = rdkafka::TopicPartitionList::new();
    offsets
        .add_partition_offset(
            &reply,
            client.getConsumerAssignments()[&reply],
            rdkafka::Offset::Offset(1),
        )
        .unwrap();
    client.commitOffsets(offsets.clone()).await.unwrap();
    let check = client
        .currentConsumer()
        .await
        .unwrap()
        .committed_offsets(offsets, Duration::from_secs(4))
        .unwrap();
    assert_eq!(check.elements()[0].offset(), rdkafka::Offset::Offset(1));
    peer.close().await.unwrap();
    {
        let log = states.lock().unwrap();
        assert!(log.iter().any(|s| s == "rebalancing"));
        assert!(log.iter().any(|s| s == "connected"));
        assert_eq!(log.last().unwrap(), "disconnected");
    }
    timeout(Duration::from_secs(15), async {
        while client
            .currentConsumer()
            .await
            .unwrap()
            .assignment()
            .unwrap()
            .count()
            != 2
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        client
            .send(json!(request), json!("remaining"))
            .await
            .unwrap(),
        "remaining"
    );

    let mut slow = client
        .request(json!(request), json!("long"), Default::default())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(950)).await;
    for n in 0..160 {
        // Nest KafkaParser.decode only parses arrays and objects.
        assert_eq!(slow.next().await.unwrap().unwrap(), json!(n.to_string()));
    }
    assert!(slow.next().await.is_none());

    if let Some(peer_script) = std::env::var_os("NEST_TEST_KAFKA_PEER") {
        let selected = client.getConsumerAssignments()[&reply].to_string();
        let topic = reply.clone();
        let result = tokio::task::spawn_blocking(move || {
            std::process::Command::new("node")
                .arg(peer_script)
                .args([client_group, topic, selected])
                .status()
        })
        .await
        .unwrap()
        .unwrap();
        assert!(
            result.success(),
            "NestJS did not receive a distinct partition"
        );
        timeout(Duration::from_secs(15), async {
            while client
                .currentConsumer()
                .await
                .unwrap()
                .assignment()
                .unwrap()
                .count()
                != 2
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
    }
    if let Some(signal) = failover {
        let consumer = client.currentConsumer().await.unwrap();
        let name = request.clone();
        let leader = move || {
            let metadata = consumer
                .fetch_metadata(Some(&name), Duration::from_secs(2))
                .ok()?;
            metadata
                .topics()
                .first()?
                .partitions()
                .first()
                .map(|p| p.leader())
        };
        assert_eq!(leader(), Some(3));
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(signal)
            .unwrap();
        timeout(Duration::from_secs(40), async {
            while !matches!(leader(), Some(1 | 2)) {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            client
                .send(json!(request), json!("after-failover"))
                .await
                .unwrap(),
            "after-failover"
        );
    }
    client.close().await.unwrap();
    assert!(client.getConsumerAssignments().is_empty());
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

#[test]
fn assignment_preserves_previous_and_handles_corrupt_metadata() {
    use nest_microservices::{KafkaReplyPartitionAssigner as A, PreviousAssignment};
    let prev = PreviousAssignment::from([("t".into(), 2)]);

    let wire = A::protocol(&["t".into()], &prev).unwrap();
    let mut expected = vec![0, 1, 0, 0, 0, 1, 0, 1, b't', 0, 0, 0, 30];
    let data = br#"{"previousAssignment":{"t":2}}"#;
    expected[12] = data.len() as u8;
    expected.extend(data);
    assert_eq!(wire, expected);
    assert_eq!(A::decodeMember(&wire), (vec!["t".into()], prev.clone()));
    for n in 0..wire.len() {
        assert!(A::decodeMember(&wire[..n]).1.is_empty())
    }

    assert!(A::decodePreviousAssignment(b"bad").is_empty());
    let members = [("a".into(), prev.clone()), ("b".into(), prev)].into();
    let result = A::assign(&members, &[("t".into(), vec![0, 1, 2, 3])]);
    assert_eq!(result["a"]["t"], [2, 1]);
    assert_eq!(result["b"]["t"], [0, 3]);
}
#[test]
fn terminal_null_is_distinct_from_empty_completion() {
    use nest_microservices::{KafkaResponseDeserializer, enums::kafka_headers::*};
    use rdkafka::message::{Header, OwnedHeaders, OwnedMessage};
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: CORRELATION_ID,
            value: Some("a"),
        })
        .insert(Header {
            key: NEST_IS_DISPOSED,
            value: Some("1"),
        });
    let packet = |h| {
        KafkaResponseDeserializer::deserialize(&OwnedMessage::new(
            None,
            None,
            "t".into(),
            rdkafka::Timestamp::NotAvailable,
            0,
            1,
            Some(h),
        ))
        .unwrap()
    };
    assert_eq!(packet(headers.clone()).response, Some(json!(null)));
    assert!(
        packet(headers.insert(Header {
            key: NEST_NO_RESPONSE,
            value: Some("1")
        }))
        .response
        .is_none()
    );
}

#[cfg(feature = "kafka-tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a SASL_SSL test cluster supporting both SCRAM mechanisms"]
async fn secure_scram_group_joins_and_commits() {
    use nest_microservices::ClientKafkaProxy;
    for mechanism in ["SCRAM-SHA-256", "SCRAM-SHA-512"] {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let topic = format!("secure-{id}");
        let reply = format!("{topic}.reply");
        let mut options = KafkaOptions {
            brokers: std::env::var("NEST_TEST_KAFKA_BROKERS").unwrap(),
            groupId: id,
            timeout: Duration::from_secs(20),
            ..Default::default()
        };
        options.properties.extend([
            ("security.protocol".into(), "SASL_SSL".into()),
            (
                "ssl.ca.location".into(),
                std::env::var("NEST_TEST_KAFKA_CA").unwrap(),
            ),
            ("sasl.mechanism".into(), mechanism.into()),
            (
                "sasl.username".into(),
                std::env::var("NEST_TEST_KAFKA_USER").unwrap(),
            ),
            (
                "sasl.password".into(),
                std::env::var("NEST_TEST_KAFKA_PASSWORD").unwrap(),
            ),
        ]);
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &options.brokers);
        for (key, value) in &options.properties {
            cfg.set(key, value);
        }
        let admin: AdminClient<DefaultClientContext> = cfg.create().unwrap();
        for created in admin
            .create_topics(
                &[NewTopic::new(&reply, 1, TopicReplication::Fixed(1))],
                &AdminOptions::new().request_timeout(Some(Duration::from_secs(8))),
            )
            .await
            .unwrap()
        {
            created.unwrap();
        }
        let client = ClientKafka::new(options).unwrap();
        client
            .on(
                "error",
                Arc::new(move |err| eprintln!("{mechanism}: {err}")),
            )
            .unwrap();
        client.subscribeToResponseOf(json!(topic));
        client.connect().await.unwrap();
        assert_eq!(client.getConsumerAssignments().get(&reply), Some(&0));
        let mut offsets = rdkafka::TopicPartitionList::new();
        offsets
            .add_partition_offset(&reply, 0, rdkafka::Offset::Offset(0))
            .unwrap();
        client.commitOffsets(offsets.clone()).await.unwrap();
        let stored = client
            .currentConsumer()
            .await
            .unwrap()
            .committed_offsets(offsets, Duration::from_secs(4))
            .unwrap();
        assert_eq!(stored.elements()[0].offset(), rdkafka::Offset::Offset(0));
        client.close().await.unwrap();
    }
}

#[cfg(feature = "kafka-tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires the isolated OAuth/SCRAM Kafka broker fixture"]
async fn kafka_oauth_provider_refreshes_the_reply_group_and_preserves_rpc() {
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use nest_microservices::KafkaOAuthToken;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    let requested = Arc::new(AtomicUsize::new(0));
    let issued = requested.clone();
    let mut options = KafkaOptions {
        brokers: std::env::var("NEST_TEST_KAFKA_BROKERS").unwrap(),
        groupId: uuid::Uuid::new_v4().simple().to_string(),
        timeout: Duration::from_secs(25),
        ..Default::default()
    };
    options.properties.insert(
        "ssl.ca.location".into(),
        std::env::var("NEST_TEST_KAFKA_CA").unwrap(),
    );
    options.oauthBearerProvider = Some(Arc::new(move || {
        let serial = issued.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let expires = now + 8;
            // Kafka's unsecured local testing validator accepts this fixture JWT.
            let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
            let claims = URL_SAFE_NO_PAD.encode(
                json!({
                    "sub":"test", "iat":now, "exp":expires, "jti":serial.to_string()
                })
                .to_string(),
            );
            Ok(KafkaOAuthToken {
                value: format!("{header}.{claims}."),
                principalName: "test".into(),
                expiresAtMs: (expires * 1000) as i64,
            })
        })
    }));

    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &options.brokers)
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanism", "PLAIN")
        .set(
            "sasl.username",
            std::env::var("NEST_TEST_KAFKA_USER").unwrap(),
        )
        .set(
            "sasl.password",
            std::env::var("NEST_TEST_KAFKA_PASSWORD").unwrap(),
        )
        .set("ssl.ca.location", &options.properties["ssl.ca.location"]);
    let admin: AdminClient<DefaultClientContext> = config.create().unwrap();
    let topic = format!("oauth-{}", options.groupId);
    let reply = format!("{topic}.reply");
    for created in admin
        .create_topics(
            &[
                NewTopic::new(&topic, 1, TopicReplication::Fixed(1)),
                NewTopic::new(&reply, 1, TopicReplication::Fixed(1)),
            ],
            &AdminOptions::new().request_timeout(Some(Duration::from_secs(10))),
        )
        .await
        .unwrap()
    {
        created.unwrap();
    }
    drop(admin);

    let server = Arc::new(Server::default());
    server.addHandler(topic.as_str(), false, |value, _| async move {
        Ok(RpcResult::Value(value))
    });
    let transport = ServerKafka::new(server, options.clone());
    transport.on(
        "error",
        Arc::new(|err| eprintln!("OAuth server event {err}")),
    );
    transport.listen().await.unwrap();
    let client = ClientKafka::new(options).unwrap();
    client
        .on(
            "error",
            Arc::new(|err| eprintln!("OAuth client event {err}")),
        )
        .unwrap();
    client.subscribeToResponseOf(json!(topic));
    assert_eq!(
        client.send(json!(topic), json!("before")).await.unwrap(),
        "before"
    );
    let count = requested.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(9)).await;
    assert!(requested.load(Ordering::SeqCst) > count);
    assert_eq!(
        client.send(json!(topic), json!("after")).await.unwrap(),
        "after"
    );
    client.close().await.unwrap();
    transport.close().await.unwrap();
}
