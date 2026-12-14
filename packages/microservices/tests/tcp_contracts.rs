use nest_microservices::{
    ClientProxy, ClientTCP, ClientTcpOptions, PacketMetadata, RpcResult, ServerTCP, TcpOptions,
};
use serde_json::json;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::sync::Notify;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_correlates_concurrent_requests_and_retains_unicode_metadata() {
    let server = ServerTCP::new(TcpOptions {
        address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        ..Default::default()
    });
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (signal, wait) = (started.clone(), release.clone());
    server.server().addHandler("slow", false, move |data, _| {
        let (signal, wait) = (signal.clone(), wait.clone());
        async move {
            signal.notify_one();
            wait.notified().await;
            Ok(RpcResult::Value(data))
        }
    });
    server.server().addHandler(
        json!({"operation":"fast","version":1}),
        false,
        |value, context| async move {
            Ok(RpcResult::Value(json!([
                value,
                context.getMetadata()["trace"]
            ])))
        },
    );
    let address = server.listen().await.unwrap();
    let client = ClientTCP::new(address, ClientTcpOptions::default());
    let slow = tokio::spawn({
        let client = client.clone();
        async move { client.send("slow".into(), json!("🙂")).await.unwrap() }
    });
    started.notified().await;
    let mut fast = client
        .request(
            json!({"version":1,"operation":"fast"}),
            json!("Tiếng Việt 🌍"),
            PacketMetadata::from([("trace".into(), "a".into())]),
        )
        .await
        .unwrap();
    use futures_util::StreamExt;
    assert_eq!(
        fast.next().await.unwrap().unwrap(),
        json!(["Tiếng Việt 🌍", "a"])
    );
    release.notify_one();
    assert_eq!(slow.await.unwrap(), json!("🙂"));
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn tcp_preserves_null_responses_and_missing_handler_errors() {
    let server = ServerTCP::new(TcpOptions {
        address: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    server
        .server()
        .addHandler("null", false, |value, _| async move {
            Ok(RpcResult::Value(value))
        });
    let client = ClientTCP::new(server.listen().await.unwrap(), ClientTcpOptions::default());
    assert_eq!(
        client.send("null".into(), json!(null)).await.unwrap(),
        json!(null)
    );
    assert!(client.send("unknown".into(), json!(null)).await.is_err());
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_performance() {
    use std::time::{Duration, Instant};
    let server = ServerTCP::new(TcpOptions {
        address: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    server
        .server()
        .addHandler("echo", false, |value, _| async move {
            Ok(RpcResult::Value(value))
        });
    let client = ClientTCP::new(server.listen().await.unwrap(), ClientTcpOptions::default());
    for clients in [1, 16] {
        let mut tasks = tokio::task::JoinSet::new();
        let start = Instant::now();
        for id in 0..clients {
            let client = client.clone();
            tasks.spawn(async move {
                let mut times = Vec::new();
                for seq in 0..512 / clients {
                    let payload = json!([id, seq]);
                    let before = Instant::now();
                    let reply = client.send("echo".into(), payload.clone()).await.unwrap();
                    times.push(before.elapsed());
                    assert_eq!(reply, payload);
                }
                times
            });
        }
        let mut samples = Vec::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(task) = tasks.join_next().await {
                samples.extend(task.unwrap());
            }
        })
        .await
        .unwrap();
        let throughput = 512.0 / start.elapsed().as_secs_f64();
        assert_eq!(samples.len(), 512);
        samples.sort_unstable();
        let p95 = samples[(samples.len() * 95).div_ceil(100) - 1];
        eprintln!("tcp.echo.c{clients} ops/s={throughput:.1} p95={p95:?}");
        assert!(p95 < Duration::from_millis(100));
    }
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn tcp_matches_exact_before_normalizing_json_strings() {
    let server = ServerTCP::new(TcpOptions {
        address: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    for (pattern, answer) in [
        (json!("1.0"), "literal"),
        (json!(1), "number"),
        (json!({"a":1,"b":2}), "object"),
    ] {
        server
            .server()
            .addHandler(pattern, false, move |_, _| async move {
                Ok(RpcResult::Value(json!(answer)))
            });
    }
    let client = ClientTCP::new(server.listen().await.unwrap(), ClientTcpOptions::default());
    for (key, answer) in [
        ("1.0", "literal"),
        ("1.00", "number"),
        (r#"{"b":2, "a":1}"#, "object"),
    ] {
        assert_eq!(
            client.send(json!(key), json!(null)).await.unwrap(),
            json!(answer)
        );
    }
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_consumer_resumes_without_losing_tcp_stream_packets() {
    use futures_util::StreamExt;
    let server = ServerTCP::new(TcpOptions {
        address: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    server.server().addHandler("stream", false, |_, _| async {
        Ok(RpcResult::Stream(Box::pin(futures_util::stream::iter(
            (0..128).map(|i| Ok(json!(i))),
        ))))
    });
    let client = ClientTCP::new(
        server.listen().await.unwrap(),
        ClientTcpOptions {
            packetQueue: 1,
            ..Default::default()
        },
    );
    let mut stream = client
        .request(json!("stream"), json!(null), Default::default())
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    for i in 0..128 {
        assert_eq!(stream.next().await.unwrap().unwrap(), json!(i));
    }
    assert!(stream.next().await.is_none());
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn dns_lookup_includes_host_address_and_family_before_connect() {
    let server = ServerTCP::new(TcpOptions {
        address: ([127, 0, 0, 1], 0).into(),
        ..Default::default()
    });
    let addr = server.listen().await.unwrap();
    let client = ClientTCP::fromHost("localhost", addr.port(), Default::default());
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let entries = observed.clone();
    client
        .onPayload(
            "lookup".into(),
            Arc::new(move |payload| {
                entries.lock().unwrap().push(
                    payload
                        .downcast_ref::<nest_microservices::events::TcpLookup>()
                        .unwrap()
                        .clone(),
                );
            }),
        )
        .unwrap();
    client.connect().await.unwrap();
    assert!(
        observed
            .lock()
            .unwrap()
            .iter()
            .any(|item| item.host == "localhost"
                && item.address == Some(addr.ip())
                && item.family == Some(4)
                && item.error.is_none())
    );
    client.close().await.unwrap();
    server.close().await.unwrap();
}
