//! R6 native contracts; source-only regression coverage, not executed here.
use nest_core::adapters::{HttpRequest, HttpValue, MemoryHttpAdapter};
use nest_core::exceptions::external_exceptions_handler::ExternalFilterMetadata;
use nest_core::guards::guards_consumer::Guard;
use nest_core::injector::instance_wrapper::{ContextId, InjectionToken, Instance};
use nest_core::interfaces::module_definition_interface::{ModuleDefinition, NativeModule};
use nest_core::{
    CallHandlerWithArgs, Controller, EventSource, ExternalContextCreator,
    ExternalContextDefinition, ExternalEnhancers, MessageEvent, Module, ModuleRef,
    MountConflictPolicy, NativeParamDecorator, NativeResultStream, NestFactory, NestFactoryOptions,
    RouteTreeChild, RouteTreeEntry, RouteTreeNode, RouterModule, SsePushSender,
    createParamDecorator,
};
use std::{
    any::TypeId,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[tokio::test]
async fn push_queue_minimum_weight_overflow_and_cancellation() {
    for event in [
        MessageEvent::default(),
        MessageEvent {
            retry: Some(1000),
            ..Default::default()
        },
        MessageEvent {
            comment: Some(String::new()),
            ..Default::default()
        },
        MessageEvent {
            data: Some(HttpValue::from("")),
            ..Default::default()
        },
        MessageEvent {
            r#type: Some("changed".into()),
            ..Default::default()
        },
        MessageEvent {
            r#type: Some("changed".into()),
            data: Some(HttpValue::from("")),
            ..Default::default()
        },
    ] {
        let (sender, mut receiver) = SsePushSender::channel(32);
        sender.send(event.clone()).unwrap();
        sender.send(event.clone()).unwrap();
        assert_eq!(sender.pendingDataLength(), 32);
        assert!(sender.send(event).is_err());
        assert!(sender.isClosed());
        assert!(receiver.next().await.is_err());
        assert_eq!(sender.pendingDataLength(), 0);
    }
}
#[tokio::test]
async fn push_queue_counts_utf16_data_and_acknowledges_previous_read() {
    let (sender, mut receiver) = SsePushSender::channel(100);
    let event = MessageEvent {
        data: Some(HttpValue::String("😀".repeat(20))),
        ..Default::default()
    };
    sender.send(event.clone()).unwrap();
    sender.send(event.clone()).unwrap();
    assert_eq!(sender.pendingDataLength(), 80);
    assert_eq!(receiver.next().await.unwrap(), Some(event.clone()));
    assert_eq!(sender.pendingDataLength(), 80);
    assert_eq!(receiver.next().await.unwrap(), Some(event));
    assert_eq!(sender.pendingDataLength(), 40);
    receiver.cancel();
    assert!(sender.isClosed());
    assert_eq!(sender.pendingDataLength(), 0);
}
#[tokio::test]
async fn push_queue_single_large_event_and_zero_limit() {
    let large = MessageEvent {
        data: Some(HttpValue::String("a".repeat(128))),
        ..Default::default()
    };
    let (sender, mut receiver) = SsePushSender::channel(16);
    sender.send(large.clone()).unwrap();
    assert_eq!(receiver.next().await.unwrap(), Some(large.clone()));
    receiver.setPendingDataLength(0);
    for _ in 0..10 {
        sender.send(large.clone()).unwrap();
    }
    drop(sender);
    for _ in 0..10 {
        assert_eq!(receiver.next().await.unwrap(), Some(large.clone()));
    }
    assert!(receiver.next().await.unwrap().is_none());
}
#[tokio::test]
async fn configured_budget_checks_preexisting_queue() {
    let (sender, mut receiver) = SsePushSender::channel(0);
    sender.send(MessageEvent::default()).unwrap();
    sender.send(MessageEvent::default()).unwrap();
    receiver.setPendingDataLength(16);
    assert!(sender.isClosed());
    assert!(receiver.next().await.is_err());
}
#[test]
fn sse_null_data_and_explicit_ids() {
    use nest_core::router::sse_stream::SseStream;
    let mut stream = SseStream::new();
    assert_eq!(
        stream
            .writeMessage(&MessageEvent {
                id: Some("given".into()),
                data: Some(HttpValue::Null),
                ..Default::default()
            })
            .unwrap(),
        "id: given\n\n"
    );
    assert_eq!(
        stream
            .writeMessage(&MessageEvent {
                data: Some(HttpValue::from("")),
                ..Default::default()
            })
            .unwrap(),
        "id: 1\ndata: \n\n"
    );
    assert_eq!(
        stream
            .writeMessage(&MessageEvent {
                comment: Some("heartbeat".into()),
                ..Default::default()
            })
            .unwrap(),
        ": heartbeat\n\n"
    );
    assert_eq!(
        stream.writeMessage(&MessageEvent::default()).unwrap(),
        "id: 2\n\n"
    );
}

static SHARED: AtomicUsize = AtomicUsize::new(0);
static EXTERNAL: AtomicUsize = AtomicUsize::new(0);
fn shared_guard() -> Guard {
    Arc::new(|host| {
        Box::pin(async move {
            assert!(matches!(host.getType(), "http" | "rpc"));
            SHARED.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        })
    })
}
fn rpc_guard() -> Guard {
    Arc::new(|host| {
        Box::pin(async move {
            assert_eq!(host.getType(), "rpc");
            EXTERNAL.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        })
    })
}
fn rpc_filter() -> ExternalFilterMetadata {
    ExternalFilterMetadata {
        statuses: vec![400],
        func: Arc::new(|_, _| {
            Box::pin(async { Ok(Some(Arc::new("rpc-filter".to_owned()) as Instance)) })
        }),
    }
}
fn custom() -> NativeParamDecorator {
    createParamDecorator(
        Arc::new(|data, host| {
            Box::pin(async move {
                assert_eq!(host.getType(), "http");
                Ok(Arc::new(data.unwrap_or_default()) as Instance)
            })
        }),
        vec![Arc::new(|metadata, index| {
            metadata
                .parameterSchemas
                .insert(index, Arc::new("native-schema".to_owned()));
            metadata
                .params
                .iter_mut()
                .find(|p| p.index == index)
                .unwrap()
                .pipes
                .push(Arc::new(|value, metadata| {
                    Box::pin(async move {
                        assert_eq!(
                            metadata
                                .schema
                                .as_ref()
                                .unwrap()
                                .downcast_ref::<String>()
                                .unwrap(),
                            "native-schema"
                        );
                        let result = value.downcast_ref::<String>().unwrap().to_uppercase();
                        Ok(Arc::new(result) as Instance)
                    })
                }));
        })],
    )
}
#[derive(Default)]
struct Mixed;
#[Controller(path = "mixed", guards = [shared_guard()], external_filters = [rpc_filter()])]
impl Mixed {
    #[Get("custom")]
    fn custom(&self, #[Custom(decorator = custom(), "native")] value: String) -> String {
        value
    }
    #[Sse(path = "pull", maxPendingDataLength = 1)]
    fn pull(&self) -> NativeResultStream {
        NativeResultStream::fromValues([Arc::new(HttpValue::from("a long event")) as Instance])
    }
    #[UseGuards(rpc_guard())]
    fn rpc(&self) {}
}
#[Module(controllers = [Mixed])]
#[derive(Default)]
struct Mounted;
#[tokio::test]
async fn custom_descriptor_enhancer_runs_and_pull_events_are_not_size_capped() {
    let app = NestFactory::create(
        &Mounted::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let response = app
        .dispatch(HttpRequest::new("GET", "/mixed/custom"))
        .await
        .unwrap();
    assert_eq!(response.status, Some(200));
    assert_eq!(
        response.body.unwrap().downcast_ref::<HttpValue>(),
        Some(&HttpValue::from("NATIVE"))
    );
    let response = app
        .dispatch(HttpRequest::new("GET", "/mixed/pull"))
        .await
        .unwrap();
    assert_eq!(response.status, Some(200));
    assert_eq!(response.headers.get("pragma").unwrap(), &["no-cache"]);
    let body = response.body.unwrap();
    let HttpValue::Bytes(bytes) = body.downcast_ref::<HttpValue>().unwrap() else {
        panic!("expected streamed bytes");
    };
    assert!(
        std::str::from_utf8(bytes)
            .unwrap()
            .contains("data: a long event")
    );
    app.close().await.unwrap();
}
#[tokio::test]
async fn mixed_controller_external_method_uses_class_and_method_enhancers() {
    let _handler = Mixed::rpc;
    let app = NestFactory::createApplicationContext(
        &Mounted::definition(),
        NestFactoryOptions::default(),
    )
    .await
    .unwrap();
    let creator = ExternalContextCreator::new(app.container());
    let key = app.selectedModuleKey();
    let module = app.container().getModuleByKey(&key).unwrap();
    let host = InjectionToken::of::<Mixed>();
    let context = ContextId::new();
    ModuleRef::new(app.container(), &module)
        .resolveController(&host, &context)
        .await
        .unwrap();
    let definition = ExternalContextDefinition {
        controller: TypeId::of::<Mixed>(),
        methodName: "rpc".into(),
        contextType: "rpc".into(),
        metadataKey: "rpc:args".into(),
        parameters: Default::default(),
        paramsFactory: None,
        enhancers: ExternalEnhancers::default(),
        options: Default::default(),
    };
    let callback: CallHandlerWithArgs = Arc::new(|_| {
        Box::pin(async {
            Ok(Arc::new(nest_core::RouteFailure(
                nest_core::exceptions::base_exception_filter::HttpError::new(400, "bad"),
            )) as Instance)
        })
    });
    let handler = creator
        .createForHostInContext(definition, callback, &key, &host, &context, false)
        .await
        .unwrap();
    let before = EXTERNAL.load(Ordering::SeqCst);
    let result = handler(vec![]).await.unwrap().downcast::<String>().unwrap();
    assert_eq!(&*result, "rpc-filter");
    assert_eq!(EXTERNAL.load(Ordering::SeqCst), before + 1);
    assert!(SHARED.load(Ordering::SeqCst) > 0);
    app.close(None).await.unwrap();
}
#[test]
fn mount_policy_preserves_strict_and_supports_last_registration() {
    let token = InjectionToken::of::<Mounted>();
    let routes = vec![
        RouteTreeEntry {
            path: "old".into(),
            module: Some(token.clone()),
            children: vec![],
        },
        RouteTreeEntry {
            path: "new".into(),
            module: Some(token.clone()),
            children: vec![],
        },
    ];
    assert!(RouterModule::new_with_policy(&routes, MountConflictPolicy::Reject).is_err());
    assert_eq!(
        RouterModule::new(&routes)
            .unwrap()
            .getModulePath(&token),
        Some("/new")
    );
    let nested = vec![
        RouteTreeNode {
            path: "old".into(),
            module: None,
            children: vec![RouteTreeChild::Module(token.clone())],
        },
        RouteTreeNode {
            path: "new".into(),
            module: Some(token.clone()),
            children: vec![],
        },
    ];
    assert_eq!(
        RouterModule::new_nested(&nested)
            .unwrap()
            .getModulePath(&token),
        Some("/new")
    );
}
fn mounts() -> ModuleDefinition {
    let token = InjectionToken::of::<Mounted>();
    RouterModule::register_with_policy(
        &vec![
            RouteTreeEntry {
                path: "old".into(),
                module: Some(token.clone()),
                children: vec![],
            },
            RouteTreeEntry {
                path: "new".into(),
                module: Some(token),
                children: vec![],
            },
        ],
        MountConflictPolicy::LastWins,
    )
    .unwrap()
}
#[Module(imports = [Mounted], dynamic_imports = [mounts()])]
#[derive(Default)]
struct MountRoot;
#[tokio::test]
async fn last_wins_mount_policy_reaches_application_router() {
    let app = NestFactory::create(
        &MountRoot::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    assert_eq!(
        app.dispatch(HttpRequest::new("GET", "/old/mixed/custom"))
            .await
            .unwrap()
            .status,
        Some(404)
    );
    assert_eq!(
        app.dispatch(HttpRequest::new("GET", "/new/mixed/custom"))
            .await
            .unwrap()
            .status,
        Some(200)
    );
    app.close().await.unwrap();
}

#[test]
fn stream_detection_chunk_and_content_type_native_values() {
    use nest_core::router::streaming_body::{
        StreamingBody, WebResponse, inferContentType, isStreamingBody, isWebResponse,
        toResponseChunk,
    };
    let stream: Instance = Arc::new(StreamingBody::fromValues(vec![]));
    assert!(isStreamingBody(&stream));
    assert!(!isWebResponse(&stream));
    for body in [None, Some(StreamingBody::fromValues(vec![]))] {
        let response: Instance = Arc::new(WebResponse {
            status: 200,
            headers: Default::default(),
            body,
            fetched: false,
        });
        assert!(isWebResponse(&response));
        assert!(isStreamingBody(&response));
    }
    for value in [
        HttpValue::Null,
        HttpValue::from("text"),
        HttpValue::Number(1.0),
        HttpValue::Object(Default::default()),
        HttpValue::Array(vec![]),
        HttpValue::Bytes(vec![]),
    ] {
        assert!(!isStreamingBody(&(Arc::new(value) as Instance)));
    }
    for (value, bytes, mime) in [
        (HttpValue::from(""), vec![], "text/plain; charset=utf-8"),
        (
            HttpValue::from("chunk"),
            b"chunk".to_vec(),
            "text/plain; charset=utf-8",
        ),
        (
            HttpValue::Bytes(vec![0, 255]),
            vec![0, 255],
            "application/octet-stream",
        ),
        (
            HttpValue::Number(1.0),
            b"1\n".to_vec(),
            "application/x-ndjson",
        ),
        (
            HttpValue::Array(vec![HttpValue::Number(1.0)]),
            b"[1]\n".to_vec(),
            "application/x-ndjson",
        ),
        (
            HttpValue::Object(
                [("a".to_owned(), HttpValue::Number(1.0))]
                    .into_iter()
                    .collect(),
            ),
            b"{\"a\":1}\n".to_vec(),
            "application/x-ndjson",
        ),
    ] {
        assert_eq!(inferContentType(&value), mime);
        assert_eq!(toResponseChunk(value).unwrap(), bytes);
    }
}
#[tokio::test]
async fn readable_first_chunk_pull_and_cancel_contract() {
    use nest_core::router::streaming_body::{
        BodySource, ChunkFuture, StreamingBody, cancelStreamingBody, isStreamingBodyConsumed,
        openStreamingBody, toReadable,
    };
    struct Counted {
        reads: Arc<AtomicUsize>,
        cancels: Arc<AtomicUsize>,
    }
    impl BodySource for Counted {
        fn next(&mut self) -> ChunkFuture<'_> {
            Box::pin(async move {
                self.reads.fetch_add(1, Ordering::SeqCst);
                Ok(Some(HttpValue::from("next")))
            })
        }
        fn cancel(&mut self) {
            self.cancels.fetch_add(1, Ordering::SeqCst);
        }
    }
    let reads = Arc::new(AtomicUsize::new(0));
    let cancels = Arc::new(AtomicUsize::new(0));
    let body = StreamingBody::new(Counted {
        reads: reads.clone(),
        cancels: cancels.clone(),
    });
    assert!(!isStreamingBodyConsumed(&body));
    let mut readable = toReadable(openStreamingBody(&body).unwrap(), vec![]);
    assert!(isStreamingBodyConsumed(&body));
    assert_eq!(readable.next().await.unwrap(), Some(vec![]));
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(readable.next().await.unwrap(), Some(b"next".to_vec()));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    drop(readable);
    assert_eq!(cancels.load(Ordering::SeqCst), 1);
    let unread = StreamingBody::new(Counted {
        reads: reads.clone(),
        cancels: cancels.clone(),
    });
    cancelStreamingBody(&unread).await;
    assert!(isStreamingBodyConsumed(&unread));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(cancels.load(Ordering::SeqCst), 2);
    cancelStreamingBody(&unread).await;
    assert_eq!(cancels.load(Ordering::SeqCst), 2);
}
#[test]
fn fetched_and_local_web_response_header_contracts() {
    use nest_core::router::streaming_body::{WebResponse, getWebResponseHeaders};
    let mut response = WebResponse {
        status: 200,
        headers: [
            ("content-length".into(), vec!["10".into()]),
            ("content-encoding".into(), vec!["gzip".into()]),
            ("connection".into(), vec!["keep-alive".into()]),
            ("set-cookie".into(), vec!["a=1".into(), "b=2".into()]),
            ("x-value".into(), vec!["ok".into()]),
        ]
        .into_iter()
        .collect(),
        body: None,
        fetched: false,
    };
    let local = getWebResponseHeaders(&response);
    assert_eq!(local.len(), 4);
    assert!(!local.contains_key("set-cookie"));
    response.fetched = true;
    let fetched = getWebResponseHeaders(&response);
    assert_eq!(
        fetched,
        [("x-value".to_owned(), vec!["ok".to_owned()])]
            .into_iter()
            .collect()
    );
    response.headers.remove("content-encoding");
    assert_eq!(getWebResponseHeaders(&response)["content-length"], ["10"]);
}
#[tokio::test]
async fn context_utils_maps_key_and_native_missing_arguments() {
    use nest_core::helpers::context_utils::ContextUtils;
    let utils = ContextUtils;
    assert_eq!(utils.mapParamType("3:1"), "3");
    assert_eq!(utils.mapParamType("3"), "3");
    let factory = utils.getContextFactory("rpc", None, None);
    let host = factory(vec![]);
    assert_eq!(host.getType(), "rpc");
    assert_eq!(host.getClass(), None);
    assert_eq!(host.getHandler(), None);
    assert_eq!(ContextUtils::getArgumentsLength(&[]).unwrap(), 0);
    let values = ContextUtils::createNullArray(3);
    assert_eq!(values.len(), 3);
    assert!(
        values
            .iter()
            .all(|value| value.downcast_ref::<HttpValue>() == Some(&HttpValue::Null))
    );
}
#[test]
fn sse_formats_object_attributes_multiline_and_reused_events() {
    use nest_core::router::sse_stream::SseStream;
    let mut stream = SseStream::new();
    let message = MessageEvent {
        data: Some(HttpValue::from("hello\nworld")),
        ..Default::default()
    };
    assert_eq!(
        stream.writeMessage(&message).unwrap(),
        "id: 1\ndata: hello\ndata: world\n\n"
    );
    assert_eq!(
        stream.writeMessage(&message).unwrap(),
        "id: 2\ndata: hello\ndata: world\n\n"
    );
    assert!(message.id.is_none());
    let message = MessageEvent {
        r#type: Some("tea-time".into()),
        id: Some("0".into()),
        retry: Some(0),
        comment: Some("\nsecond".into()),
        data: Some(HttpValue::Object(
            [("hello".into(), HttpValue::from("world"))]
                .into_iter()
                .collect(),
        )),
    };
    assert_eq!(
        stream.writeMessage(&message).unwrap(),
        "event: tea-time\nid: 0\nretry: 0\n: \n: second\ndata: {\"hello\":\"world\"}\n\n"
    );
    for message in [
        MessageEvent {
            comment: Some("only".into()),
            ..Default::default()
        },
        MessageEvent {
            comment: Some("with-type".into()),
            r#type: Some("notice".into()),
            ..Default::default()
        },
        MessageEvent {
            comment: Some("with-retry".into()),
            retry: Some(1000),
            ..Default::default()
        },
        MessageEvent {
            comment: Some("with-data".into()),
            data: Some(HttpValue::from("hello")),
            ..Default::default()
        },
    ] {
        let formatted = stream.writeMessage(&message).unwrap();
        assert_eq!(
            formatted.contains("id: "),
            message.r#type.is_some() || message.retry.is_some() || message.data.is_some()
        );
    }
}
