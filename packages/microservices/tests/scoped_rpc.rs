use nest_core::{
    Injectable, Module, NestFactory, NestFactoryOptions,
    interfaces::module_definition_interface::NativeModule,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
static DROPS: AtomicUsize = AtomicUsize::new(0);
impl Drop for Host {
    fn drop(&mut self) {
        DROPS.fetch_add(1, Ordering::SeqCst);
    }
}
#[derive(Default)]
#[Module(providers=[Host])]
struct Root;
use nest_microservices::{
    ClientProxy, ClientTCP, ClientTcpOptions, RequestContextHost, RpcContextCreator, ServerTCP,
    TcpOptions,
};
static BUILDS: AtomicUsize = AtomicUsize::new(0);
struct Host(Arc<RequestContextHost>, usize);
#[Injectable(scope = REQUEST)]
impl Host {
    #[Inject]
    fn new(#[Inject("REQUEST")] request: Arc<RequestContextHost>) -> Self {
        Self(request, BUILDS.fetch_add(1, Ordering::SeqCst))
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_packets_get_distinct_injected_requests() {
    let app =
        NestFactory::createApplicationContext(&Root::definition(), NestFactoryOptions::embedded())
            .await
            .unwrap();
    let server = ServerTCP::new(TcpOptions {
        address: (std::net::Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    let mut binding = RpcContextCreator::<Host>::new(&app, "echo").unwrap();
    let intercepted = Arc::new(AtomicUsize::new(0));
    let hits = intercepted.clone();
    binding
        .metadata()
        .enhancers
        .interceptors
        .push(Arc::new(move |ctx, next| {
            let hits = hits.clone();
            Box::pin(async move {
                assert_eq!(ctx.getType(), "rpc");
                let output = next().await;
                hits.fetch_add(1, Ordering::SeqCst);
                output
            })
        }));
    binding.metadata().enhancers.pipes.push(Arc::new(|raw, _| {
        Box::pin(async move {
            let number = raw
                .downcast_ref::<serde_json::Value>()
                .unwrap()
                .as_i64()
                .unwrap();
            Ok(Arc::new(json!(number + 10)) as nest_core::injector::instance_wrapper::Instance)
        })
    }));
    binding.metadata().enhancers.guards.push(Arc::new(|ctx| {
        Box::pin(async move { Ok(ctx.getType() == "rpc") })
    }));
    server
        .server()
        .addScopedHandler("echo", false, binding, |host, data, _| async move {
            assert_eq!(host.0.getPattern(), &json!("echo"));
            assert_eq!(
                host.0.getData().as_i64().unwrap() + 10,
                data.as_i64().unwrap()
            );
            Ok(json!([data, host.1]))
        });
    let client = ClientTCP::new(server.listen().await.unwrap(), ClientTcpOptions::default());
    let (a, b) = tokio::join!(
        client.send(json!("echo"), json!(1)),
        client.send(json!("echo"), json!(2))
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a[0], 11);
    assert_eq!(b[0], 12);
    assert_ne!(a[1], b[1]);
    client.close().await.unwrap();
    server.close().await.unwrap();
    assert_eq!(intercepted.load(Ordering::SeqCst), 2);
    assert_eq!(DROPS.load(Ordering::SeqCst), 2);
    app.close(None).await.unwrap();
}

use nest_microservices::{NativeTransport, RpcContext, Transport};
static EVENTS: AtomicUsize = AtomicUsize::new(0);
struct Listener(Arc<RequestContextHost>);
#[nest_core::Controller(scope=REQUEST)]
impl Listener {
    #[Inject]
    fn new(#[Inject("REQUEST")] request: Arc<RequestContextHost>) -> Self {
        Self(request)
    }
    #[MessagePattern(["add","plus"], Transport::TCP)]
    async fn add(
        &self,
        #[Payload("number")] n: serde_json::Value,
        #[Ctx] ctx: RpcContext,
    ) -> serde_json::Value {
        assert_eq!(self.0.data["number"], n);
        assert_eq!(ctx.transport, Transport::TCP);
        assert_eq!(ctx.getSocketRef().copied(), ctx.getPeer());
        json!(n.as_u64().unwrap() + 1)
    }
    #[MessagePattern("other", Transport::REDIS)]
    fn other(&self) -> serde_json::Value {
        json!("wrong transport")
    }
    #[EventPattern("note")]
    fn note(&self, #[Payload] data: serde_json::Value) {
        EVENTS.fetch_add(data.as_u64().unwrap() as usize, Ordering::SeqCst);
    }
}
#[derive(Default)]
#[Module(controllers=[Listener])]
struct ListenerApp;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_transport_discovers_controller_patterns_on_each_start() {
    let app = NestFactory::createApplicationContext(
        &ListenerApp::definition(),
        NestFactoryOptions::embedded(),
    )
    .await
    .unwrap();
    let server = ServerTCP::new(TcpOptions {
        address: (std::net::Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    });
    for cycle in 1..=2 {
        server.start(app.clone()).await.unwrap();
        let addr = server.listen().await.unwrap();
        let client = ClientTCP::new(addr, ClientTcpOptions::default());
        assert_eq!(
            client
                .send(json!("add"), json!({"number":41}))
                .await
                .unwrap(),
            json!(42)
        );
        assert_eq!(
            client
                .send(json!("plus"), json!({"number":1}))
                .await
                .unwrap(),
            2
        );
        assert!(client.send(json!("other"), json!(null)).await.is_err());
        client
            .emit(json!("note"), json!(1), Default::default())
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while EVENTS.load(Ordering::SeqCst) < cycle {
                tokio::task::yield_now().await
            }
        })
        .await
        .unwrap();
        client.close().await.unwrap();
        server.stop().await.unwrap();
        assert_eq!(EVENTS.load(Ordering::SeqCst), cycle);
    }
    app.close(None).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn microservice_init_hooks_and_driver_events_are_ordered() {
    let server = Arc::new(ServerTCP::new(TcpOptions {
        address: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    }));
    let svc = NestFactory::createMicroservice(
        &ListenerApp::definition(),
        NestFactoryOptions::embedded(),
        server.clone(),
    )
    .await
    .unwrap();

    let server = Arc::new(ServerTCP::new(TcpOptions {
        address: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    }));
    svc.createServer(server.clone()).unwrap();
    let listening = Arc::new(std::sync::Mutex::new(None));
    let assigned = listening.clone();
    svc.onPayload(
        "listening",
        Arc::new(move |value| {
            *assigned.lock().unwrap() = value.downcast_ref::<std::net::SocketAddr>().copied()
        }),
    )
    .unwrap();
    use futures_util::StreamExt;
    let mut stream = Box::pin(svc.statusStream().unwrap());
    let events = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen = events.clone();
    svc.status(Arc::new(move |status| {
        seen.lock().unwrap().push(status.into())
    }))
    .unwrap();
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = order.clone();
    svc.registerPreRequestHook(vec![Arc::new(move |ctx, next| {
        let seen = seen.clone();
        Box::pin(async move {
            assert_eq!(ctx.getType(), "rpc");
            seen.lock().unwrap().push("pre");
            let value = next().await;
            seen.lock().unwrap().push("post");
            value
        })
    })]);
    let seen = order.clone();
    svc.useGlobalGuards(vec![Arc::new(move |_| {
        seen.lock().unwrap().push("guard");
        Box::pin(async { Ok(true) })
    })])
    .unwrap();
    let seen = order.clone();
    svc.useGlobalInterceptors(vec![Arc::new(move |_, next| {
        seen.lock().unwrap().push("interceptor");
        next()
    })])
    .unwrap();
    svc.init().await.unwrap();
    svc.init().await.unwrap();
    assert!(server.getAddress().await.is_none());
    svc.listen().await.unwrap();
    let client = ClientTCP::new(server.getAddress().await.unwrap(), Default::default());
    assert_eq!(
        client
            .send(json!("add"), json!({"number":8}))
            .await
            .unwrap(),
        9
    );
    assert_eq!(
        *order.lock().unwrap(),
        ["pre", "guard", "interceptor", "post"]
    );
    client.close().await.unwrap();
    svc.close().await.unwrap();
    svc.close().await.unwrap();
    assert!(listening.lock().unwrap().unwrap().port() > 0);
    assert_eq!(stream.next().await.unwrap(), "connected");
    assert_eq!(stream.next().await.unwrap(), "disconnected");
    assert_eq!(*events.lock().unwrap(), ["connected", "disconnected"]);
}

#[tokio::test]
async fn async_strategy_and_close_do_not_terminate_the_shared_context() {
    let app = NestFactory::createApplicationContext(
        &ListenerApp::definition(),
        NestFactoryOptions::embedded(),
    )
    .await
    .unwrap();
    let driver = Arc::new(ServerTCP::new(TcpOptions {
        address: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    }));
    let srv = driver.clone();
    let svc = nest_microservices::createMicroserviceAsync(
        app.clone(),
        Default::default(),
        vec![],
        move |values| async move {
            assert!(values.is_empty());
            Ok(nest_microservices::MicroserviceOptions::Custom(srv))
        },
    )
    .await
    .unwrap();
    svc.setIsConnectedToApplication(true);
    svc.listen().await.unwrap();
    assert!(driver.getAddress().await.is_some());
    svc.close().await.unwrap();
    assert!(driver.getAddress().await.is_none());
    app.init().await.unwrap();
    app.close(None).await.unwrap();
}

#[tokio::test]
async fn preview_does_not_bind_and_direct_enhancers_are_in_the_snapshot() {
    let mut options = NestFactoryOptions::embedded();
    options.context.preview = true;
    options.context.snapshot = true;
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    options.context.instanceDecorator = Some(Arc::new(move |instance| {
        seen.fetch_add(1, Ordering::Relaxed);
        Ok(instance)
    }));
    let server = Arc::new(ServerTCP::new(TcpOptions {
        address: "127.0.0.1:0".parse().unwrap(),
        ..Default::default()
    }));
    let app = NestFactory::createMicroservice(&ListenerApp::definition(), options, server.clone())
        .await
        .unwrap();
    let before = count.load(Ordering::Relaxed);
    app.useGlobalGuards(vec![Arc::new(|_| Box::pin(async { Ok(true) }))])
        .unwrap();
    assert_eq!(count.load(Ordering::Relaxed), before + 1);
    assert!(
        app.getApplicationContext()
            .container()
            .serializedGraph()
            .toString()
            .contains("rpc-direct-guard")
    );
    app.init().await.unwrap();
    assert!(app.listen().await.is_err());
    assert!(server.getAddress().await.is_none());
    app.close().await.unwrap();
}
#[test]
fn numeric_and_symbol_driver_payloads_keep_their_types() {
    use nest_common::interfaces::TransportEventKey;
    use nest_microservices::events::DriverEvents;
    let bus = DriverEvents::default();
    let values = Arc::new(std::sync::Mutex::new(vec![]));
    for key in [
        TransportEventKey::Number(9),
        TransportEventKey::symbol::<Root>(),
    ] {
        let values = values.clone();
        bus.onPayload(
            key,
            Arc::new(move |v| {
                values
                    .lock()
                    .unwrap()
                    .push(*v.downcast_ref::<u64>().unwrap())
            }),
        );
    }
    bus.emitPayload("9", 1u64);
    bus.emitPayload(9i64, 2u64);
    bus.emitPayload(TransportEventKey::symbol::<Root>(), 3u64);
    assert_eq!(*values.lock().unwrap(), [2, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn live_transport_swap_is_shared_and_rolls_back_when_bind_fails() {
    fn make(port: u16) -> Arc<ServerTCP> {
        Arc::new(ServerTCP::new(TcpOptions {
            address: ([127, 0, 0, 1], port).into(),
            ..Default::default()
        }))
    }
    let first = make(0);
    let app = NestFactory::createMicroservice(
        &ListenerApp::definition(),
        NestFactoryOptions::embedded(),
        first.clone(),
    )
    .await
    .unwrap();
    let peer = app.clone();
    app.listen().await.unwrap();
    let addr = first.getAddress().await.unwrap();
    let next = make(addr.port());
    peer.replaceServer(next.clone()).await.unwrap();
    assert!(first.getAddress().await.is_none());
    assert!(Arc::ptr_eq(
        &app.unwrap().downcast::<ServerTCP>().unwrap(),
        &next
    ));
    let busy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let error = app
        .replaceServer(make(busy.local_addr().unwrap().port()))
        .await
        .unwrap_err();
    assert!(error.contains("restored"), "{error}");
    assert!(Arc::ptr_eq(
        &peer.unwrap().downcast::<ServerTCP>().unwrap(),
        &next
    ));
    let client = ClientTCP::new(addr, Default::default());
    assert_eq!(
        client
            .send(json!("add"), json!({"number":91}))
            .await
            .unwrap(),
        92
    );
    client.close().await.unwrap();
    peer.close().await.unwrap();
    assert!(app.replaceServer(make(0)).await.is_err());
    assert!(next.getAddress().await.is_none());
}
