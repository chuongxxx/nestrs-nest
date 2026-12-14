use futures_util::{SinkExt, StreamExt};
use nest_core::{Controller, Module, interfaces::module_definition_interface::NativeModule};
use nest_platform_ws::{WsAdapter, WsAdapterOptions};
use nest_testing::{Test, TestingModuleOptions};
use nest_websockets::{Gateway, GatewayReply, WebSocketsController, WsResponse};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Default)]
struct Routes;
#[Controller]
impl Routes {
    #[Get("health")]
    fn health(&self) -> String {
        "healthy".into()
    }
}
#[derive(Default)]
#[Module(controllers = [Routes],providers=[EchoGateway])]
struct Root;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shares_http_listener_and_dispatches_websocket_events() {
    let disconnects = Arc::new(AtomicUsize::new(0));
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
                .subscribeMessage("echo", |value, _| async move {
                    Ok(GatewayReply::Event(WsResponse {
                        event: "reply".into(),
                        data: value,
                    }))
                })
                .onDisconnect({
                    let disconnects = disconnects.clone();
                    move |_| {
                        disconnects.fetch_add(1, Ordering::Relaxed);
                        async { Ok(()) }
                    }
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
    let adapter = Arc::new(
        WsAdapter::new(
            gateways,
            WsAdapterOptions {
                maxConcurrentMessages: 2,
                ..Default::default()
            },
        )
        .withListener(dedicated_addr.port(), secure),
    );
    app.useWebSocketAdapter(adapter.clone()).unwrap();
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
        let (mut isolated, _) =
            tokio_tungstenite::client_async(format!("wss://{dedicated_addr}/ws"), encrypted)
                .await
                .unwrap();
        isolated
            .send(Message::text(r#"{"event":"echo","data":17}"#))
            .await
            .unwrap();
        let reply = isolated.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(reply.to_text().unwrap()).unwrap(),
            json!({"event":"separate","data":17})
        );
        isolated.close(None).await.unwrap();
    })
    .await
    .unwrap();
    timeout(Duration::from_secs(5), async {
        let mut tcp = TcpStream::connect(addr).await.unwrap();
        tcp.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        tcp.read_to_string(&mut response).await.unwrap();
        assert!(
            response.starts_with("HTTP/1.1 200") && response.ends_with("healthy"),
            "{response}"
        );
        let (mut socket, _) = connect_async(format!("ws://{addr}/ws")).await.unwrap();
        socket
            .send(Message::text(
                r#"{"event":"auto","data":{"value":"found"}}"#,
            ))
            .await
            .unwrap();
        let frame = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(frame.to_text().unwrap()).unwrap(),
            json!({"event":"autoReply","data":"found"})
        );
        for frame in ["bad json", r#"{"event":"unregistered","data":7}"#] {
            socket.send(Message::text(frame)).await.unwrap();
        }
        socket
            .send(Message::text(r#"{"event":"echo","data":"chào"}"#))
            .await
            .unwrap();
        let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap(),
            json!({"event":"reply","data":"chào"})
        );
        adapter.setMessageParser(Some(Arc::new(|frame| match frame {
            b"skip" => None,
            b"panic" => panic!("parser failure"),
            b"custom" => Some(WsResponse {
                event: "echo".into(),
                data: json!("parsed"),
            }),
            _ => None,
        })));
        for s in ["skip", "panic", "custom"] {
            socket.send(Message::text(s)).await.unwrap();
        }
        let parsed = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&parsed).unwrap(),
            json!({"event":"reply","data":"parsed"})
        );
        adapter.setMessageParser(None);
        for i in 1..=4 {
            socket
                .send(Message::text(format!(r#"{{"event":"pair","data":{i}}}"#)))
                .await
                .unwrap();
        }
        let mut received = Vec::new();
        for _ in 0..4 {
            received.push(
                socket
                    .next()
                    .await
                    .unwrap()
                    .unwrap()
                    .into_text()
                    .unwrap()
                    .to_string(),
            );
        }
        received.sort();
        assert_eq!(received, ["1", "2", "3", "4"]);
        socket.close(None).await.unwrap();
        app.close().await.unwrap();
        assert!(
            tokio::net::TcpStream::connect(dedicated_addr)
                .await
                .is_err()
        );
    })
    .await
    .unwrap();
    assert_eq!(disconnects.load(Ordering::Relaxed), 1);
}

struct EchoGateway(Arc<nest_websockets::GatewayClient>);
#[nest_websockets::WebSocketGateway(scope=REQUEST,namespace="/")]
impl EchoGateway {
    #[Inject]
    fn new(#[Inject("REQUEST")] client: Arc<nest_websockets::GatewayClient>) -> Self {
        Self(client)
    }
    #[SubscribeMessage("auto")]
    #[UseGuards(Di(SocketGuard))]
    async fn echo(
        &self,
        #[MessageBody("value")] data: Value,
        #[ConnectedSocket] socket: nest_websockets::GatewayClient,
    ) -> WsResponse {
        assert_eq!(socket.id(), self.0.id());
        assert!(GUARDED.load(Ordering::SeqCst));
        WsResponse {
            event: "autoReply".into(),
            data,
        }
    }
}
static GUARDED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
struct SocketGuard(Arc<nest_websockets::GatewayClient>);
#[nest_core::Injectable(scope=REQUEST)]
impl SocketGuard {
    #[Inject]
    fn new(#[Inject("REQUEST")] client: Arc<nest_websockets::GatewayClient>) -> Self {
        Self(client)
    }
}
impl nest_core::helpers::context_utils::CanActivate for SocketGuard {
    fn canActivate(
        self: Arc<Self>,
        ctx: nest_core::helpers::execution_context_host::ExecutionContextHost,
    ) -> nest_core::guards::guards_consumer::GuardFuture {
        Box::pin(async move {
            let valid = ctx.getType() == "ws"
                && ctx
                    .getTypedArg::<nest_websockets::GatewayClient>(0)
                    .is_some_and(|c| c.id() == self.0.id());
            GUARDED.store(valid, Ordering::SeqCst);
            Ok(valid)
        })
    }
}

#[tokio::test]
async fn reject_inconsistent_hosts_on_a_shared_gateway_port() {
    let app = nest_core::NestFactory::createApplicationContext(
        &Root::definition(),
        nest_core::NestFactoryOptions::embedded(),
    )
    .await
    .unwrap();
    for first in [None, Some("127.0.0.1")] {
        let controller = WebSocketsController::default();
        for (name, host) in [("first", first), ("second", Some("localhost"))] {
            let mut gateway = Gateway::fromMetadata(
                nest_websockets::GatewayMetadata::new("/", 9876, name).unwrap(),
            );
            if let Some(host) = host {
                gateway = gateway.withHost(host)
            }
            controller.registerGateway(gateway).unwrap();
        }
        assert!(controller.discoverListeners(&app).is_err());
    }
    app.close(None).await.unwrap();
}
