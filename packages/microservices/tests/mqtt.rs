#![cfg(feature = "mqtt")]

use nest_microservices::{
    ClientMqtt, ClientProxy, MqttOptions, RpcResult, Server, ServerMqtt, Transport,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a local MQTT 5 broker at NEST_TEST_MQTT_PORT"]
async fn mqtt_delivers_wildcard_requests_and_metadata() {
    let options = MqttOptions {
        port: std::env::var("NEST_TEST_MQTT_PORT")
            .unwrap()
            .parse()
            .unwrap(),
        ..MqttOptions::default()
    };
    let server = Arc::new(Server::default());
    server.addHandler("users/+", false, |value, context| async move {
        assert_eq!(context.transport, Transport::MQTT);
        let mqtt = context.mqtt().unwrap();
        assert!(mqtt.getTopic().starts_with("users/"));
        assert_eq!(mqtt.getPacket().topic.as_ref(), mqtt.getTopic().as_bytes());
        assert_eq!(context.pattern, "users/+");
        Ok(RpcResult::Value(value))
    });
    let (events, mut received) = mpsc::channel(1);
    server.addHandler("updated", true, move |value, context| {
        let events = events.clone();
        async move {
            events.send((value, context.metadata)).await.unwrap();
            Ok(RpcResult::Empty)
        }
    });
    let transport = ServerMqtt::new(server, options.clone());
    transport.listen().await.unwrap();
    let client = ClientMqtt::new(options).unwrap();
    let packets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sent = packets.clone();
    client
        .on(
            "packetsend",
            Arc::new(move |_| {
                sent.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }),
        )
        .unwrap();
    let (first, second) = tokio::join!(
        client.send(json!("users/17"), json!("chào")),
        client.send(json!("users/23"), json!(null)),
    );
    assert_eq!(first.unwrap(), json!("chào"));
    assert_eq!(second.unwrap(), json!(null));
    client
        .emitRecord(
            json!("updated"),
            nest_microservices::MqttRecordBuilder::new(json!(17))
                .setQoS(nest_microservices::external_mqtt::QoS::AtLeastOnce)
                .setDup(true)
                .setProperties(nest_microservices::external_mqtt::PublishProperties {
                    user_properties: vec![("trace".into(), "abc".into())],
                    ..Default::default()
                })
                .build(),
        )
        .await
        .unwrap();
    let (event, metadata) = timeout(Duration::from_secs(3), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event, json!(17));
    assert_eq!(metadata.get("trace").unwrap(), "abc");
    assert_eq!(packets.load(std::sync::atomic::Ordering::SeqCst), 3);
    client.close().await.unwrap();
    transport.close().await.unwrap();
}

#[tokio::test]
async fn lost_puback_reconnects_and_retransmits_with_dup() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn frame(socket: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
        let header = socket.read_u8().await.unwrap();
        let mut size = 0usize;
        for i in 0..4 {
            let b = socket.read_u8().await.unwrap();
            size |= ((b & 127) as usize) << (7 * i);
            if b < 128 {
                break;
            }
        }
        assert!(size < 4096);
        let mut data = vec![0; size];
        socket.read_exact(&mut data).await.unwrap();
        (header, data)
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = ClientMqtt::new(MqttOptions {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
        ..Default::default()
    })
    .unwrap();

    let lifecycle = Arc::new(std::sync::Mutex::new(vec![]));
    for key in ["connect", "offline", "reconnect", "close", "end"] {
        let log = lifecycle.clone();
        client
            .on(key, Arc::new(move |_| log.lock().unwrap().push(key)))
            .unwrap();
    }
    let broker = async {
        let mut first = None;
        for flags in [0x32, 0x3a] {
            let (mut socket, _) = listener.accept().await.unwrap();
            assert_eq!(frame(&mut socket).await.0, 0x10);
            socket.write_all(&[0x20, 3, 0, 0, 0]).await.unwrap();
            let (header, data) = frame(&mut socket).await;
            assert_eq!(header, flags);
            let offset = 2 + u16::from_be_bytes([data[0], data[1]]) as usize;
            if let Some(before) = first.take() {
                assert_eq!(data, before);
                socket
                    .write_all(&[0x40, 2, data[offset], data[offset + 1]])
                    .await
                    .unwrap();
                // Keep the session open after PUBACK until the publisher closes.
                let mut byte = [0u8; 1];
                let _ = socket.read(&mut byte).await;
            } else {
                first = Some(data);
            }
        }
    };
    let send = client.emitRecord(
        json!("lost"),
        nest_microservices::MqttRecordBuilder::new(json!("data"))
            .setQoS(nest_microservices::external_mqtt::QoS::AtLeastOnce)
            .build(),
    );
    timeout(Duration::from_secs(7), async {
        tokio::join!(broker, async { send.await.unwrap() });
    })
    .await
    .unwrap();
    client.close().await.unwrap();
    let events = lifecycle.lock().unwrap();
    assert_eq!(
        &events[..4],
        &["connect", "offline", "reconnect", "connect"]
    );
    assert!(events.contains(&"end") && events.contains(&"close"));
}
