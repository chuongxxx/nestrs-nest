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
    assert_eq!(DROPS.load(Ordering::SeqCst), 2);
    app.close(None).await.unwrap();
}
