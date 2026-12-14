#![cfg(feature = "redis")]

use nest_microservices::{
    ClientProxy, ClientRedis, RedisOptions, RpcResult, Server, ServerRedis, Transport,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a Redis broker at NEST_TEST_REDIS_URL"]
async fn redis_correlates_requests_and_dispatches_events() {
    let options = RedisOptions {
        url: std::env::var("NEST_TEST_REDIS_URL").unwrap(),
        ..RedisOptions::default()
    };
    let server = Arc::new(Server::default());
    server.addHandler("sum", false, |value, context| async move {
        assert_eq!(context.transport, Transport::REDIS);
        assert_eq!(context.redis().unwrap().getChannel(), "sum");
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
    let transport = ServerRedis::new(server, options.clone());
    transport.listen().await.unwrap();
    let client = ClientRedis::new(options).unwrap();

    let log = Arc::new(std::sync::Mutex::new(vec![]));
    for key in ["connect", "ready", "end"] {
        let seen = log.clone();
        client
            .on(
                key,
                Arc::new(move |role| seen.lock().unwrap().push((key, role.to_string()))),
            )
            .unwrap();
    }
    let fast = client.send(json!("sum"), json!({"delay":0, "output": "chào"}));
    let slow = client.send(json!("sum"), json!({"delay":1, "output": null}));
    let (slow, fast) = tokio::join!(slow, fast);
    assert_eq!(slow.unwrap(), json!(null));
    assert_eq!(fast.unwrap(), json!("chào"));
    client
        .emit(
            json!("updated"),
            json!(17),
            [("trace".into(), "abc".into())].into(),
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
    let log = log.lock().unwrap();
    for role in ["pub", "sub"] {
        for event in ["connect", "ready", "end"] {
            assert!(log.contains(&(event, role.to_string())), "{log:?}");
        }
    }
}

#[tokio::test]
async fn warning_listeners_follow_new_publisher_and_subscriber_connections() {
    use nest_microservices::RedisWarning;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    async fn command(reader: &mut (impl AsyncBufReadExt + Unpin)) -> Option<Vec<String>> {
        let mut line = String::new();
        if reader.read_line(&mut line).await.unwrap() == 0 {
            return None;
        }
        let count = line
            .trim()
            .strip_prefix('*')
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut args = Vec::with_capacity(count);
        for _ in 0..count {
            line.clear();
            reader.read_line(&mut line).await.unwrap();
            let length = line
                .trim()
                .strip_prefix('$')
                .unwrap()
                .parse::<usize>()
                .unwrap();
            let mut bytes = vec![0; length + 2];
            reader.read_exact(&mut bytes).await.unwrap();
            args.push(String::from_utf8(bytes[..length].to_vec()).unwrap());
        }
        Some(args)
    }

    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let fixture = tokio::spawn(async move {
        for index in 0..3 {
            let (stream, _) = socket.accept().await.unwrap();
            tokio::spawn(async move {
                let (reader, mut output) = stream.into_split();
                let mut reader = BufReader::new(reader);
                while let Some(args) = command(&mut reader).await {
                    match args[0].to_ascii_uppercase().as_str() {
                        "HELLO" => output.write_all(b"%1\r\n+proto\r\n:3\r\n").await.unwrap(),
                        "SUBSCRIBE" => {
                            let channel = &args[1];
                            let ack = format!(">3\r\n+subscribe\r\n+{channel}\r\n:1\r\n");
                            output.write_all(ack.as_bytes()).await.unwrap();
                            output
                                .write_all(b">2\r\n+warning\r\n+subscriber warning\r\n")
                                .await
                                .unwrap();
                        }
                        "PUBLISH" if index == 1 => {
                            output
                                .write_all(b">2\r\n+warning\r\n+publisher warning\r\n:1\r\n")
                                .await
                                .unwrap();
                        }
                        _ => output.write_all(b"+OK\r\n").await.unwrap(),
                    }
                }
            });
        }
    });
    let client = ClientRedis::new(RedisOptions {
        url: format!("redis://{addr}/?protocol=resp3"),
        ..Default::default()
    })
    .unwrap();

    let subscribe = || {
        let (sender, receiver) = mpsc::unbounded_channel();
        client
            .onPayload(
                "warning".into(),
                Arc::new(move |event| {
                    let event = event.downcast_ref::<RedisWarning>().unwrap();
                    let data: String = redis::from_redis_value(&event.data[0]).unwrap();
                    let _ = sender.send((event.role, data));
                }),
            )
            .unwrap();
        receiver
    };

    timeout(Duration::from_secs(5), async {
        let mut early = subscribe();
        client.connect().await.unwrap();
        let mut late = subscribe();
        client.close().await.unwrap();
        client.connect().await.unwrap();
        let response = client
            .request(json!("sample"), json!("data"), Default::default())
            .await
            .unwrap();
        for events in [&mut early, &mut late] {
            let mut result = vec![events.recv().await.unwrap(), events.recv().await.unwrap()];
            result.sort();
            assert_eq!(
                result,
                [
                    ("pub", "publisher warning".into()),
                    ("sub", "subscriber warning".into()),
                ]
            );
            assert!(events.try_recv().is_err());
        }
        drop(response);
        client.close().await.unwrap();
        fixture.await.unwrap();
    })
    .await
    .unwrap();
}
