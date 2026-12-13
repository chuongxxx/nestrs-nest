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
use nest_websockets::*;
struct Host(Arc<GatewayClient>, AtomicUsize);
#[Injectable(scope = REQUEST)]
impl Host {
    #[Inject]
    fn new(#[Inject("REQUEST")] client: Arc<GatewayClient>) -> Self {
        Self(client, AtomicUsize::new(0))
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_messages_share_only_their_own_connection() {
    let app =
        NestFactory::createApplicationContext(&Root::definition(), NestFactoryOptions::embedded())
            .await
            .unwrap();
    let mut binding = WsContextCreator::<Host>::new(&app, "echo").unwrap();
    let guards = Arc::new(AtomicUsize::new(0));
    let count = guards.clone();
    binding
        .metadata()
        .enhancers
        .guards
        .push(Arc::new(move |ctx| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(ctx.getType() == "ws") })
        }));
    let controller = Arc::new(WebSocketsController::default());
    controller
        .registerGateway(Gateway::new("/").subscribeScopedMessage(
            "echo",
            binding,
            |host, data, ctx| async move {
                assert_eq!(host.0.id(), ctx.client.id());
                if data.is_null() {
                    return Err(WsException::new("invalid"));
                }
                Ok(GatewayReply::Value(json!(
                    host.1.fetch_add(1, Ordering::SeqCst)
                )))
            },
        ))
        .unwrap();
    let client = || GatewayClient::new("same".into(), "/".into(), |_| async { Ok(()) });
    let first = client();
    let second = client();
    let send = |c: GatewayClient| {
        let controller = controller.clone();
        tokio::spawn(async move {
            let GatewayReply::Value(v) = controller
                .handleMessage("echo", json!(true), c)
                .await
                .unwrap()
            else {
                panic!()
            };
            v.as_u64().unwrap()
        })
    };
    let (a, b, c) = tokio::join!(
        send(first.clone()),
        send(first.clone()),
        send(second.clone())
    );
    let mut values = [a.unwrap(), b.unwrap()];
    values.sort();
    assert_eq!(values, [0, 1]);
    assert_eq!(c.unwrap(), 0);
    let error = controller
        .handleMessage("echo", json!(null), second.clone())
        .await
        .unwrap_err();
    assert_eq!(error.getError(), &json!("invalid"));
    assert_eq!(guards.load(Ordering::SeqCst), 4);
    controller.handleDisconnect(first.clone()).await;
    assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    assert!(
        controller
            .handleMessage("echo", json!(1), first)
            .await
            .is_err()
    );
    controller.handleDisconnect(second).await;
    assert_eq!(DROPS.load(Ordering::SeqCst), 2);
    app.close(None).await.unwrap();
}

#[tokio::test]
async fn retries_only_generated_causes_and_respects_redaction() {
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = sent.clone();
    let client = GatewayClient::new("id".into(), "/".into(), move |reply| {
        sink.lock().unwrap().push(reply.data);
        async { Err(WsException::new("write failed")) }
    });
    let filter = BaseWsExceptionFilter::default();
    let input = json!({"secret":"hidden"});
    let cause = Some(("echo", &input));
    assert!(
        filter
            .catchWithCause(
                &client,
                &WsException::new("bad"),
                cause,
                |pattern, _| json!(pattern)
            )
            .await
            .is_err()
    );
    assert!(
        filter
            .catch(&client, &WsException::new(json!({"cause":123})), cause)
            .await
            .is_err()
    );
    assert!(
        BaseWsExceptionFilter {
            includeCause: false
        }
        .catch(&client, &WsException::new("bad"), cause)
        .await
        .is_err()
    );
    assert_eq!(
        *sent.lock().unwrap(),
        vec![
            json!({"status":"error","message":"bad","cause":"echo"}),
            json!({"status":"error","message":"bad"}),
            json!({"cause":123}),
            json!({"status":"error","message":"bad"})
        ]
    );
}
