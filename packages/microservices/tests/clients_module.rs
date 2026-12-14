use nest_core::{
    Injectable, Module, NestFactory, NestFactoryOptions,
    injector::instance_wrapper::InjectionToken,
    interfaces::{AsyncModuleOptions, module_definition_interface::NativeModule},
};
use nest_microservices::*;
use serde_json::json;
use std::{
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
static ADDR: OnceLock<SocketAddr> = OnceLock::new();
fn options() -> ClientOptions {
    ClientOptions::Tcp {
        address: *ADDR.get().unwrap(),
        options: Default::default(),
    }
}
struct Consumer(Arc<Client>, Arc<Client>);
#[Injectable]
impl Consumer {
    #[Inject]
    fn new(#[Inject("A")] a: Arc<Client>, #[Inject("B")] b: Arc<Client>) -> Self {
        Self(a, b)
    }
}
#[derive(Default)]
#[Module(imports=[ClientsModule::register(vec![ClientsProvider::new("A",options())]),ClientsModule::registerAsync(vec![ClientsProviderAsyncOptions::new("B",AsyncModuleOptions::useFactory(vec![],|_|async{Ok(options())}))])],providers=[Consumer])]
struct Root;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_registered_both_ways_close_on_shutdown() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    ADDR.set(listener.local_addr().unwrap()).unwrap();
    let app =
        NestFactory::createApplicationContext(&Root::definition(), NestFactoryOptions::embedded())
            .await
            .unwrap();
    let service = app
        .get(&InjectionToken::of::<Consumer>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Consumer>()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(service.0.connect(), service.1.connect()).unwrap();
        let (mut a, _) = listener.accept().await.unwrap();
        let (mut b, _) = listener.accept().await.unwrap();
        app.close(None).await.unwrap();
        for socket in [&mut a, &mut b] {
            assert_eq!(
                socket.read_u8().await.unwrap_err().kind(),
                std::io::ErrorKind::UnexpectedEof
            );
        }
    })
    .await
    .unwrap();
    drop(service);
}
#[test]
fn transport_payload_classification() {
    assert!(!NatsRequestJSONDeserializer::isReply(
        &json!({"id":"42","response":"data","field":true})
    ));
    assert!(!NatsRequestJSONDeserializer::isReply(&json!({"id":"42"})));
    assert!(NatsRequestJSONDeserializer::isReply(
        &json!({"id":"42","response":null})
    ));
    assert_eq!(
        GrpcExceptionFilter::catch(GrpcNotFoundException::new("gone")),
        json!({"code":5,"message":"gone"})
    );
    assert_eq!(
        BaseRpcExceptionFilter::catch(RpcException::new("oops")),
        json!({"status":"error","message":"oops"})
    );
    assert!(isInternalErrorReply(&markInternalErrorReply()));
}
#[tokio::test]
async fn retry_is_control_and_first_matching_filter_runs_on_tcp() {
    let ctx = RpcContext {
        transport: Transport::KAFKA,
        pattern: "x".into(),
        peer: None,
        metadata: Default::default(),
        args: Default::default(),
    };
    assert!(
        RpcExceptionsHandler::default()
            .handle(KafkaRetriableException::new("retry").into(), &ctx)
            .await
            .is_none()
    );
    let server = ServerTCP::new(TcpOptions {
        address: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    });
    server.server().exceptions.setCustomFilters(vec![
        RpcFilter::new(
            |e| e.getError() == "bad",
            |_, ctx| async move {
                tokio::task::yield_now().await;
                RpcException::new(json!({"route":ctx.getPattern()}))
            },
        ),
        RpcFilter::new(|_| true, |_, _| async { RpcException::new("wrong") }),
    ]);
    server
        .server()
        .addHandler("x", false, |_, _| async { Err(RpcException::new("bad")) });
    let client = ClientTCP::new(server.listen().await.unwrap(), Default::default());
    assert_eq!(
        client
            .send(json!("x"), json!(42))
            .await
            .unwrap_err()
            .getError(),
        &json!({"route":"x"})
    );
    client.close().await.unwrap();
    server.close().await.unwrap();
}

#[test]
fn metadata_keeps_extras_and_override_identity() {
    let descriptor = EventPattern(["a", "b"], Some(Transport::NATS))
        .withExtras(serde_json::Map::from_iter([("queue".into(), json!("q"))]));
    assert_eq!(descriptor.patterns.len(), 2);
    assert!(descriptor.isEventHandler());
    assert!(!descriptor.accepts(Transport::TCP));
    let mut inherited = RpcArgs::new();
    inherited.insert("0".into(), Arc::new(Payload(0, None, vec![])));
    assert!(getParamArgsMetadata(&inherited, &inherited, 0).is_empty());
    let mut own = inherited.clone();
    own.insert("0".into(), Arc::new(Ctx(0)));
    assert_eq!(getParamArgsMetadata(&own, &inherited, 0).len(), 1);
    assert_eq!(
        IdentityDeserializer.deserialize(IdentitySerializer.serialize(json!(null))),
        json!(null)
    );
    assert_eq!(
        createGrpcMethodMetadata(
            "Example",
            "find",
            None,
            None,
            GrpcMethodStreamingType::NO_STREAMING
        ),
        json!({"service":"Example","rpc":"Find","streaming":"no_stream"})
    );
}
