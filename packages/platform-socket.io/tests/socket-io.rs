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
#[Module(providers=[ManualGateway])]
struct Root;
static CONNECTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[derive(Default)]
struct ManualGateway(std::sync::OnceLock<nest_websockets::WebSocketServer>);
#[allow(non_snake_case)]
#[nest_websockets::WebSocketGateway]
impl ManualGateway {
    fn afterInit(&self, server: nest_websockets::WebSocketServer) {
        assert!(self.0.set(server).is_ok());
    }
    fn handleConnection(&self, client: nest_websockets::GatewayClient) {
        let server = self.0.get().unwrap();
        assert_eq!(server.namespace, client.namespace());
        assert_eq!(server.clients().len(), 1);
        CONNECTED.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    async fn handleDisconnect(&self) {
        CONNECTED.store(false, std::sync::atomic::Ordering::SeqCst);
    }
    #[SubscribeMessage("manual")]
    async fn manual(
        &self,
        #[Ack] ack: nest_websockets::Ack,
        #[MessageBody("value")] data: serde_json::Value,
    ) -> serde_json::Value {
        assert!(CONNECTED.load(std::sync::atomic::Ordering::SeqCst));
        ack.send(data).unwrap();
        assert!(!ack.available());
        json!("no second response")
    }
}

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
    let dedicated = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dedicated_addr = dedicated.local_addr().unwrap();
    let metadata =
        nest_websockets::GatewayMetadata::new("/", dedicated_addr.port(), "Dedicated").unwrap();
    gateways
        .registerGateway(Gateway::fromMetadata(metadata).subscribeMessage(
            "echo",
            |value, _| async move {
                Ok(GatewayReply::Event(WsResponse {
                    event: "separate".into(),
                    data: value,
                }))
            },
        ))
        .unwrap();
    drop(dedicated);
    use nest_websockets::{ListenerOptions, rustls};
    use rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = identity.cert.der().clone();
    let tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.clone()],
            PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ));
    let secure = ListenerOptions {
        host: dedicated_addr.ip().to_string(),
        tls: Some(Arc::new(tls)),
    };
    let app = Test::createTestingModule(Root::definition())
        .compile(TestingModuleOptions::default())
        .await
        .unwrap()
        .createNestApplication();
    app.useWebSocketAdapter(Arc::new(
        IoAdapter::new(
            gateways,
            IoAdapterOptions {
                maxConcurrentMessages: 2,
                ..Default::default()
            },
        )
        .withListener(dedicated_addr.port(), secure),
    ))
    .unwrap();
    let addr = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    timeout(Duration::from_secs(4), async {
        let untrusted = tokio::net::TcpStream::connect(dedicated_addr)
            .await
            .unwrap();
        assert!(
            connector
                .connect(ServerName::try_from("wrong.invalid").unwrap(), untrusted)
                .await
                .is_err()
        );
        let tcp = tokio::net::TcpStream::connect(dedicated_addr)
            .await
            .unwrap();
        let encrypted = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let (mut isolated, _) = tokio_tungstenite::client_async(
            format!("wss://{dedicated_addr}/socket.io/?EIO=4&transport=websocket"),
            encrypted,
        )
        .await
        .unwrap();
        assert!(engine_packet(&mut isolated).await.starts_with("0{"));
        isolated.send(Message::text("40")).await.unwrap();
        assert!(engine_packet(&mut isolated).await.starts_with("40{"));
        isolated
            .send(Message::text(r#"42["echo",17]"#))
            .await
            .unwrap();
        assert_eq!(engine_packet(&mut isolated).await, r#"42["separate",17]"#);
        isolated.close(None).await.unwrap();
    })
    .await
    .unwrap();
    timeout(Duration::from_secs(5), async {
        let (mut socket, _) =
            connect_async(format!("ws://{addr}/socket.io/?EIO=4&transport=websocket"))
                .await
                .unwrap();
        assert!(engine_packet(&mut socket).await.starts_with("0{"));
        socket.send(Message::text("40")).await.unwrap();
        assert!(engine_packet(&mut socket).await.starts_with("40{"));
        socket.send(Message::text(r#"429["manual",{"value":"acknowledged"}]"#)).await.unwrap();
        assert_eq!(engine_packet(&mut socket).await,r#"439["acknowledged"]"#);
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
        socket.send(Message::text(r#"452-["echo",{"a":{"_placeholder":true,"num":0},"b":{"_placeholder":true,"num":0}}]"#)).await.unwrap();
        socket.send(Message::Binary(vec![7].into())).await.unwrap();
        socket.send(Message::Binary(vec![8].into())).await.unwrap();
        let closed=socket.next().await;
        assert!(match &closed{None|Some(Ok(Message::Close(_)))=>true,Some(Ok(Message::Text(s)))=>s.as_str()=="41"||s.as_str()=="41/",_=>false},"unexpected frame {closed:?}");
        while CONNECTED.load(std::sync::atomic::Ordering::SeqCst){tokio::task::yield_now().await;}
        app.close().await.unwrap();assert!(tokio::net::TcpStream::connect(dedicated_addr).await.is_err());
    })
    .await
    .unwrap();
}

#[test]
fn binary_references_are_compared_by_attachment_index() {
    use nest_platform_socket_io::has_repeated_binary::hasRepeatedBinary;
    let a = json!({"_placeholder":true,"num":0});
    let b = json!({"_placeholder":true,"num":1});
    assert!(hasRepeatedBinary(&json!({"body":[a,{"nested":a}]})));
    assert!(!hasRepeatedBinary(&json!([a,b,{"num":0}])));
}
