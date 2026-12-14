#![cfg(feature = "nats")]

use nest_microservices::{
    ClientNats, ClientProxy, NatsOptions, RpcResult, Server, ServerNats, Transport,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a NATS broker at NEST_TEST_NATS_URL"]
async fn nats_uses_distinct_inboxes_and_native_metadata_headers() {
    let options = NatsOptions {
        servers: vec![
            std::env::var("NEST_TEST_NATS_URL")
                .unwrap()
                .parse()
                .unwrap(),
        ],
        queue: Some("nest-rust-test".into()),
        ..NatsOptions::default()
    };
    let server = Arc::new(Server::default());
    server.addHandler("sum", false, |value, context| async move {
        assert_eq!(context.transport, Transport::NATS);
        assert_eq!(context.nats().unwrap().getSubject(), "sum");
        if value["delay"] == 1 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(RpcResult::Value(value["output"].clone()))
    });
    let (events, mut received) = mpsc::channel(1);
    server.addHandler("updated", true, move |value, context| {
        let events = events.clone();
        async move {
            events.send((value, context.metadata)).await.unwrap();
            Ok(RpcResult::Empty)
        }
    });
    let transport = ServerNats::new(server, options.clone());
    transport.listen().await.unwrap();
    let client = ClientNats::new(options).unwrap();
    let fast = client.send(json!("sum"), json!({"delay":0, "output": "chào"}));
    let slow = client.send(json!("sum"), json!({"delay":1, "output": null}));
    let (slow, fast) = tokio::join!(slow, fast);
    assert_eq!(slow.unwrap(), json!(null));
    assert_eq!(fast.unwrap(), json!("chào"));
    client
        .emitRecord(
            json!("updated"),
            nest_microservices::NatsRecordBuilder::new(json!(17))
                .setHeaders([("trace".into(), "abc".into())].into())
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
    client.close().await.unwrap();
    transport.close().await.unwrap();
}

#[tokio::test]
async fn advertised_servers_change_without_reconnecting() {
    for server_side in [false, true] {
        check_topology_updates(server_side).await;
    }
}

async fn check_topology_updates(server_side: bool) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (go, signal) = tokio::sync::oneshot::channel();
    let broker = tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        let (reader, mut out) = client.into_split();
        let mut lines = BufReader::new(reader).lines();
        let info = |port| {
            format!(
                "INFO {}\r\n",
                json!({
                    "server_id":"test","server_name":"fixture","version":"2.11.0",
                    "proto":1,"go":"go1.23","host":"127.0.0.1","port":addr.port(),
                    "max_payload":1048576,"connect_urls":[format!("127.0.0.1:{port}")]
                })
            )
        };
        out.write_all(info(4223).as_bytes()).await.unwrap();
        let mut ready = Some(signal);
        loop {
            let Some(line) = lines.next_line().await.unwrap() else {
                break;
            };
            if line == "PING" {
                out.write_all(b"PONG\r\n").await.unwrap();
                if let Some(wait) = ready.take() {
                    let bytes = info(4224);
                    let later = info(4223);
                    let (writer, read_again) = (out, lines);
                    let mut conn = (writer, read_again);
                    tokio::pin!(wait);
                    loop {
                        tokio::select! {
                            _ = &mut wait => break,
                            line = conn.1.next_line() => {
                                if line.unwrap().as_deref() == Some("PING") {
                                    conn.0.write_all(b"PONG\r\n").await.unwrap();
                                }
                            }
                        }
                    }
                    (out, lines) = conn;
                    // Duplicates and unrelated INFO must not change the baseline.
                    let updates = bytes.clone()
                        + &bytes
                        + "INFO {\"ldm\":false}\r\n"
                        + &later
                        + "INFO {\"connect_urls\":[]}\r\n"
                        + &later;
                    out.write_all(updates.as_bytes()).await.unwrap();
                }
            }
        }
    });
    let options = NatsOptions {
        servers: vec![format!("nats://{addr}").parse().unwrap()],
        ..Default::default()
    };
    let client = ClientNats::new(options.clone()).unwrap();
    let server = ServerNats::new(Arc::new(Server::default()), options);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let callback: nest_common::interfaces::TransportPayloadCallback = Arc::new(move |v| {
        let update = v
            .downcast_ref::<nest_microservices::events::ServersChangedEvent>()
            .unwrap()
            .clone();
        let _ = tx.send(update);
    });
    if server_side {
        use nest_core::NativeTransport;
        assert!(server.onTransportPayload("update".into(), callback));
        timeout(Duration::from_secs(5), server.listen())
            .await
            .unwrap()
            .unwrap();
    } else {
        client.onPayload("update".into(), callback).unwrap();
        timeout(Duration::from_secs(5), client.connect())
            .await
            .unwrap()
            .unwrap();
    }
    go.send(()).unwrap();
    let diff = timeout(Duration::from_secs(4), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(diff.added, ["127.0.0.1:4224"]);
    assert_eq!(diff.deleted, ["127.0.0.1:4223"]);
    {
        let diff = timeout(Duration::from_secs(4), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(diff.added, ["127.0.0.1:4223"]);
        assert_eq!(diff.deleted, ["127.0.0.1:4224"]);
    }
    let removed = timeout(Duration::from_secs(4), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(removed.added.is_empty());
    assert_eq!(removed.deleted, ["127.0.0.1:4223"]);
    let restored = timeout(Duration::from_secs(4), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.added, ["127.0.0.1:4223"]);
    assert!(restored.deleted.is_empty());
    if server_side {
        server.close().await.unwrap();
    } else {
        client.close().await.unwrap();
    }
    broker.abort();
}
