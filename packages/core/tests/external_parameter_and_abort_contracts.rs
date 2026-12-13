//! Regression coverage for request parameters, cancellation and HTTP responses.
use nest_core::adapters::{ConnectionOutcome, HttpRequest, HttpValue, MemoryHttpAdapter};
use nest_core::helpers::interfaces::ParamMetadata;
use nest_core::injector::instance_wrapper::{ContextId, InjectionToken, Instance};
use nest_core::interfaces::module_definition_interface::NativeModule;
use nest_core::pipes::params_token_factory::RouteParamtypes;
use nest_core::router::streaming_body::{openStreamingBody, toReadable};
use nest_core::{
    CallHandlerWithArgs, Controller, EventSource, ExternalContextCreator,
    ExternalContextDefinition, ExternalEnhancers, HyperHttpAdapter, MessageEvent, Module,
    ModuleRef, NativeParamDecorator, NestFactory, NestFactoryOptions, SsePushReceiver,
    SsePushSender, StreamingBody, createParamDecorator, createTransportParamDecorator,
};
use std::{
    any::TypeId,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

#[tokio::test]
async fn overflow_signal_reaches_readable_without_polling_and_is_latched() {
    let (sender, receiver) = SsePushSender::channel(16);
    let body = StreamingBody::fromEvents(receiver);
    let readable = toReadable(openStreamingBody(&body).unwrap(), vec![]);
    let mut signal = readable.abortSignal().unwrap();
    assert!(!*signal.borrow());
    sender.send(MessageEvent::default()).unwrap();
    assert!(sender.send(MessageEvent::default()).is_err());
    tokio::time::timeout(Duration::from_secs(1), async {
        assert!(*signal.wait_for(|value| *value).await.unwrap());
    })
    .await
    .unwrap();
    assert!(*readable.abortSignal().unwrap().borrow());
    assert_eq!(sender.pendingDataLength(), 0);
    drop(readable);
    assert!(sender.isClosed());
}
#[tokio::test]
async fn route_budget_overflow_is_latched_but_normal_cancellation_is_not_failure() {
    let (sender, mut receiver) = SsePushSender::channel(0);
    let mut signal = receiver.abortSignal().unwrap();
    sender.send(MessageEvent::default()).unwrap();
    sender.send(MessageEvent::default()).unwrap();
    receiver.setPendingDataLength(16);
    assert!(*signal.wait_for(|value| *value).await.unwrap());
    assert!(receiver.next().await.is_err());
    let (sender, mut receiver) = SsePushSender::channel(16);
    let signal = receiver.abortSignal().unwrap();
    receiver.cancel();
    assert!(sender.isClosed());
    assert!(!*signal.borrow());
}

fn shared_parameter() -> NativeParamDecorator {
    createTransportParamDecorator(
        Arc::new(|data, host| {
            Box::pin(async move {
                Ok(
                    Arc::new(format!("{}:{}", host.getType(), data.unwrap_or_default()))
                        as Instance,
                )
            })
        }),
        vec![Arc::new(|metadata| {
            metadata.schema = Some(Arc::new("shared-schema".to_owned()));
            metadata.pipes.push(Arc::new(|value, metadata| {
                Box::pin(async move {
                    assert_eq!(
                        metadata
                            .schema
                            .as_ref()
                            .unwrap()
                            .downcast_ref::<String>()
                            .unwrap(),
                        "shared-schema"
                    );
                    Ok(
                        Arc::new(value.downcast_ref::<String>().unwrap().to_uppercase())
                            as Instance,
                    )
                })
            }));
        })],
    )
}
#[derive(Default)]
struct TransportController;
#[Controller("transport")]
impl TransportController {
    #[Get("http")]
    fn http(&self, #[Custom(decorator = shared_parameter(), "data")] value: String) -> String {
        value
    }
    fn rpc(&self, #[Custom(decorator = shared_parameter(), "data")] value: String) -> String {
        value
    }
    fn ws(&self, #[Custom(decorator = shared_parameter(), "socket")] value: String) -> String {
        value
    }
}
#[Module(controllers = [TransportController])]
#[derive(Default)]
struct TransportRoot;
#[tokio::test]
async fn shared_custom_decorator_reaches_http_and_external_context_pipes() {
    let _handlers = (TransportController::rpc, TransportController::ws);
    let app = NestFactory::create(
        &TransportRoot::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let response = app
        .dispatch(HttpRequest::new("GET", "/transport/http"))
        .await
        .unwrap();
    assert_eq!(
        response.body.unwrap().downcast_ref::<HttpValue>(),
        Some(&HttpValue::from("HTTP:DATA"))
    );
    app.close().await.unwrap();
    let app = NestFactory::createApplicationContext(
        &TransportRoot::definition(),
        NestFactoryOptions::default(),
    )
    .await
    .unwrap();
    let creator = ExternalContextCreator::new(app.container());
    let key = app.selectedModuleKey();
    let module = app.container().getModuleByKey(&key).unwrap();
    let host = InjectionToken::of::<TransportController>();
    for (kind, method, expected) in [
        ("rpc", "rpc", "RPC:DATA"),
        ("rpc", "http", "RPC:DATA"),
        ("ws", "ws", "WS:SOCKET"),
    ] {
        let context = ContextId::new();
        ModuleRef::new(app.container(), &module)
            .resolveController(&host, &context)
            .await
            .unwrap();
        let definition = ExternalContextDefinition {
            controller: TypeId::of::<TransportController>(),
            methodName: method.into(),
            contextType: kind.into(),
            metadataKey: format!("{kind}:args"),
            parameters: Default::default(),
            paramsFactory: None,
            enhancers: ExternalEnhancers::default(),
            options: Default::default(),
        };
        let callback: CallHandlerWithArgs =
            Arc::new(|mut values| Box::pin(async move { Ok(values.remove(0)) }));
        let handler = creator
            .createForHostInContext(definition, callback, &key, &host, &context, false)
            .await
            .unwrap();
        assert_eq!(
            handler(vec![])
                .await
                .unwrap()
                .downcast_ref::<String>()
                .unwrap(),
            expected
        );
    }
    app.close(None).await.unwrap();
}
#[test]
fn http_only_enhancers_require_an_explicit_external_adaptation() {
    let decorator = createParamDecorator(
        Arc::new(|_, _| Box::pin(async { Ok(Arc::new(HttpValue::Null) as Instance) })),
        vec![Arc::new(|_, _| {})],
    );
    let mut metadata = ParamMetadata {
        index: 0,
        kind: RouteParamtypes::Custom,
        data: None,
        metatype: None,
        pipes: vec![],
        schema: None,
        factory: None,
    };
    assert!(decorator.applyExternal(&mut metadata).is_err());
    assert!(!decorator.apply_if_shared_external(&mut metadata).unwrap());
    let decorator =
        decorator.withExternalEnhancers(vec![Arc::new(|p| p.data = Some("adapted".into()))]);
    decorator.applyExternal(&mut metadata).unwrap();
    assert_eq!(metadata.data.as_deref(), Some("adapted"));
    assert!(metadata.factory.is_some());
}

static STALLED_RECEIVER: OnceLock<Mutex<Option<SsePushReceiver>>> = OnceLock::new();
#[derive(Default)]
struct StalledEvents;
#[Controller("events")]
impl StalledEvents {
    #[Sse(path = "stalled", maxPendingDataLength = 65536)]
    fn stalled(&self) -> StreamingBody {
        StreamingBody::fromEvents(
            STALLED_RECEIVER
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .take()
                .unwrap(),
        )
    }
}
#[Module(controllers = [StalledEvents])]
#[derive(Default)]
struct StalledRoot;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hyper_connection_aborts_when_sse_producer_overflows_without_client_reading() {
    use tokio::io::AsyncWriteExt;
    let (sender, receiver) = SsePushSender::channel(65536);
    sender
        .send(MessageEvent {
            data: Some(HttpValue::String("x".repeat(8 * 1024 * 1024))),
            ..Default::default()
        })
        .unwrap();
    *STALLED_RECEIVER
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap() = Some(receiver);
    let app = NestFactory::create(
        &StalledRoot::definition(),
        NestFactoryOptions::default(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let ready = Arc::new(tokio::sync::Notify::new());
    let notify = ready.clone();
    app.setOnResponsePrepared(Some(Arc::new(move |_, _| notify.notify_one())));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    app.setOnConnectionClosed(Some(Arc::new(move |event| {
        let _ = tx.send(event.outcome);
    })));
    let addr = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"GET /events/stalled HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), ready.notified())
        .await
        .unwrap();
    // Do not read the connection. Force queue overflow independently of Hyper.
    tokio::time::timeout(Duration::from_secs(5), async {
        while sender
            .send(MessageEvent {
                data: Some(HttpValue::String("y".repeat(65536))),
                ..Default::default()
            })
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(sender.isClosed());
    assert_eq!(sender.pendingDataLength(), 0);
    let outcome = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(outcome, ConnectionOutcome::Failed(_)));
    drop(client);
    app.close().await.unwrap();
}

#[tokio::test]
async fn response_controller_native_reply_status_headers_and_redirect_contract() {
    use nest_core::router::{
        router_execution_context::RouterExecutionContext,
        router_response_controller::{
            CustomHeader, RedirectResponse, RouterResponseController, ViewRenderer,
        },
    };
    let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    assert_eq!(controller.getStatusByMethod("POST"), 201);
    for method in [
        "GET",
        "PUT",
        "DELETE",
        "PATCH",
        "ALL",
        "OPTIONS",
        "HEAD",
        "SEARCH",
        "PROPFIND",
        "PROPPATCH",
        "MKCOL",
        "COPY",
        "MOVE",
        "LOCK",
        "UNLOCK",
        "QUERY",
    ] {
        assert_eq!(controller.getStatusByMethod(method), 200, "{method}");
    }
    for value in [
        None,
        Some(HttpValue::from("string")),
        Some(HttpValue::Object(
            [("test".into(), HttpValue::from("test"))]
                .into_iter()
                .collect(),
        )),
    ] {
        let response = RouterExecutionContext::emptyResponse();
        controller
            .apply(
                value.clone().map(|v| Arc::new(v) as Instance),
                &response,
                Some(200),
            )
            .await
            .unwrap();
        let response = response.lock().unwrap();
        assert!(response.sent && response.ended);
        assert_eq!(response.status, Some(200));
        assert_eq!(
            response
                .body
                .as_ref()
                .and_then(|v| v.downcast_ref::<HttpValue>()),
            value.as_ref()
        );
    }
    let response = RouterExecutionContext::emptyResponse();
    controller.setStatus(&response, 400).unwrap();
    controller
        .setHeaders(
            &response,
            &[
                CustomHeader {
                    name: "test".into(),
                    value: Arc::new(|| "test_value".into()),
                },
                CustomHeader {
                    name: "other".into(),
                    value: Arc::new(|| "value".into()),
                },
            ],
        )
        .unwrap();
    assert_eq!(response.lock().unwrap().status, Some(400));
    assert_eq!(response.lock().unwrap().headers["test"], ["test_value"]);
    assert_eq!(response.lock().unwrap().headers["other"], ["value"]);
    assert_eq!(
        controller.transformToResult(std::future::ready(100)).await,
        100
    );
    let value: Instance = Arc::new("ordinary".to_owned());
    assert!(Arc::ptr_eq(
        &controller
            .transformToResult(std::future::ready(value.clone()))
            .await,
        &value
    ));
    for (result, default, status, url) in [
        (
            Some(RedirectResponse {
                url: "/actual".into(),
                statusCode: Some(307),
            }),
            RedirectResponse {
                url: "/default".into(),
                statusCode: Some(301),
            },
            307,
            "/actual",
        ),
        (
            Some(RedirectResponse {
                url: "".into(),
                statusCode: None,
            }),
            RedirectResponse {
                url: "/default".into(),
                statusCode: Some(301),
            },
            301,
            "/default",
        ),
        (
            None,
            RedirectResponse {
                url: "/default".into(),
                statusCode: None,
            },
            302,
            "/default",
        ),
    ] {
        let response = RouterExecutionContext::emptyResponse();
        controller
            .redirect(result, &response, default)
            .await
            .unwrap();
        let response = response.lock().unwrap();
        assert_eq!(response.status, Some(status));
        assert_eq!(response.headers["location"], [url]);
    }
    let renderer: ViewRenderer = Arc::new(|template, model| {
        Box::pin(async move {
            assert_eq!(template, "template");
            assert_eq!(model.downcast_ref::<String>().unwrap(), "test");
            Ok("rendered".into())
        })
    });
    let response = RouterExecutionContext::emptyResponse();
    controller
        .render(
            renderer,
            "template",
            Arc::new("test".to_owned()),
            &response,
            200,
        )
        .await
        .unwrap();
    let response = response.lock().unwrap();
    assert_eq!(
        response.body.as_ref().unwrap().downcast_ref::<HttpValue>(),
        Some(&HttpValue::from("rendered"))
    );
    assert_eq!(
        response.headers["content-type"],
        ["text/html; charset=utf-8"]
    );
}

#[tokio::test]
async fn invalid_sse_and_rejected_models_leave_response_for_filters() {
    use nest_core::router::{
        router_execution_context::RouterExecutionContext,
        router_response_controller::RouterResponseController,
    };
    let controller = RouterResponseController::new(Arc::new(MemoryHttpAdapter));
    let response = RouterExecutionContext::emptyResponse();
    let request = HttpRequest::new("GET", "/events");
    let error = controller
        .sseValue(Arc::new("not a producer"), &response, &request, None)
        .await
        .unwrap_err();
    assert!(error.contains("SSE handler"));
    let rejected = nest_core::NativeResultStream::new(futures_util::stream::iter([
        Ok(Arc::new("first") as Instance),
        Err("rejected model".to_owned()),
    ]));
    let error = controller
        .render(
            Arc::new(|_, _| panic!("must not render an incomplete model")),
            "index",
            Arc::new(rejected),
            &response,
            200,
        )
        .await
        .unwrap_err();
    assert_eq!(error, "rejected model");
    let state = response.lock().unwrap();
    assert!(!state.sent && !state.ended);
    assert!(state.headers.is_empty());
    assert!(state.body.is_none());
}
