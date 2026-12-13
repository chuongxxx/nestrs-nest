use futures_util::{SinkExt, StreamExt};
use nest_core::{Module, interfaces::module_definition_interface::NativeModule};
use nest_platform_socket_io::{IoAdapter, IoAdapterOptions};
use nest_testing::{Test, TestingModuleOptions};
use nest_websockets::{Gateway, GatewayReply, WebSocketsController, WsResponse};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, connect_async, tungstenite::Message};

#[derive(Default)]
#[Module]
struct Root;

async fn engine_packet<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
) -> String {
    loop {
        let packet = socket.next().await.unwrap().unwrap().into_text().unwrap();
        if packet == "2" {
            socket.send(Message::text("3")).await.unwrap();
        } else {
            return packet.to_string();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn routes_engine_io_frames_and_acknowledgements() {
    let gateways = Arc::new(WebSocketsController::default());
    gateways
        .registerGateway(
            Gateway::new("/")
                .subscribeMessage("pair", {
                    let barrier = Arc::new(tokio::sync::Barrier::new(2));
                    let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    move |v, _| {
                        let active = active.clone();
                        let barrier = barrier.clone();
                        async move {
                            use std::sync::atomic::Ordering::SeqCst;
                            assert!(active.fetch_add(1, SeqCst) < 2);
                            barrier.wait().await;
                            tokio::task::yield_now().await;
                            active.fetch_sub(1, SeqCst);
                            Ok(GatewayReply::Value(v))
                        }
                    }
                })
                .subscribeMessage(
                    "echo",
                    |value, _| async move { Ok(GatewayReply::Value(value)) },
                )
                .subscribeMessage("publish", |value, _| async move {
                    Ok(GatewayReply::Event(WsResponse {
                        event: "published".into(),
                        data: value,
                    }))
                }),
        )
        .unwrap();
    let app = Test::createTestingModule(Root::definition())
        .compile(TestingModuleOptions::default())
        .await
        .unwrap()
        .createNestApplication();
    app.useWebSocketAdapter(Arc::new(IoAdapter::new(
        gateways,
        IoAdapterOptions {
            maxConcurrentMessages: 2,
            ..Default::default()
        },
    )))
    .unwrap();
    let addr = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    timeout(Duration::from_secs(5), async {
        let (mut socket, _) =
            connect_async(format!("ws://{addr}/socket.io/?EIO=4&transport=websocket"))
                .await
                .unwrap();
        assert!(engine_packet(&mut socket).await.starts_with("0{"));
        socket.send(Message::text("40")).await.unwrap();
        assert!(engine_packet(&mut socket).await.starts_with("40{"));
        socket
            .send(Message::text(r#"421["echo",{"sample":"chào"}]"#))
            .await
            .unwrap();
        assert_eq!(
            engine_packet(&mut socket).await,
            r#"431[{"sample":"chào"}]"#
        );
        socket
            .send(Message::text(r#"42["publish",17]"#))
            .await
            .unwrap();
        let event = engine_packet(&mut socket).await;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&event[2..]).unwrap(),
            json!(["published", 17])
        );
        socket
            .send(Message::text(
                r#"422["echo",{"event":"notice","data":false}]"#,
            ))
            .await
            .unwrap();
        assert_eq!(engine_packet(&mut socket).await, r#"42["notice",false]"#);
        for i in 1..=4 {
            socket
                .send(Message::text(format!(r#"42{i}["pair",{i}]"#)))
                .await
                .unwrap();
        }
        let mut received = Vec::new();
        for _ in 0..4 {
            received.push(engine_packet(&mut socket).await);
        }
        received.sort();
        assert_eq!(received, ["431[1]", "432[2]", "433[3]", "434[4]"]);
        socket.close(None).await.unwrap();
        app.close().await.unwrap();
    })
    .await
    .unwrap();
}
