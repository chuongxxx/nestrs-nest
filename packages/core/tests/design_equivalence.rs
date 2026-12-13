use nest_core::{
    HttpAdapterBinding, Injectable, Module, NativeTransport, NestApplicationContext, NestFactory,
    NestFactoryOptions,
    adapters::{HttpRequest, MemoryHttpAdapter, StreamFuture, http_server::ServerControl},
    injector::instance_wrapper::{ContextId, InjectionToken},
    interfaces::NativeModule,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::timeout};
const LIMIT: Duration = Duration::from_secs(4);

struct Slow;
struct Broken;
struct Pair;
static STARTED: Notify = Notify::const_new();
static RESUME: Notify = Notify::const_new();
static FINISHED: Notify = Notify::const_new();
#[Injectable(scope = REQUEST)]
impl Slow {
    #[Inject]
    async fn new() -> Self {
        STARTED.notify_one();
        RESUME.notified().await;
        FINISHED.notify_one();
        Self
    }
}
#[Injectable(scope = REQUEST)]
impl Broken {
    #[Inject(fallible)]
    async fn new() -> Result<Self, String> {
        STARTED.notified().await;
        Err("dependency refused".into())
    }
}
#[Injectable(scope = REQUEST)]
impl Pair {
    fn new(_slow: Arc<Slow>, _broken: Arc<Broken>) -> Self {
        panic!("the owner must not run after a failed dependency")
    }
}
#[Module(providers = [Slow, Broken, Pair])]
#[derive(Default)]
struct Parallel;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn constructor_reports_first_failure_without_cancelling_started_siblings() {
    let app = NestFactory::createApplicationContext(&Parallel::definition(), NestFactoryOptions::embedded())
        .await
        .unwrap();
    let context = ContextId::new();
    let result = timeout(
        LIMIT,
        app.resolve(&InjectionToken::of::<Pair>(), Some(context.clone()), None),
    )
    .await;
    RESUME.notify_one();
    let error = result.expect("waited for slow dependency").err().unwrap();
    assert!(error.contains("dependency refused"), "{error}");
    timeout(LIMIT, FINISHED.notified())
        .await
        .expect("sibling cancelled");
    timeout(
        LIMIT,
        app.resolve(&InjectionToken::of::<Slow>(), Some(context), None),
    )
    .await
    .unwrap()
    .unwrap();
}

struct Base(Option<Arc<Missing>>);
struct Missing;
#[Injectable]
impl Base {
    fn new(#[Optional] missing: Option<Arc<Missing>>) -> Self {
        Self(missing)
    }
}
struct Derived(Arc<Base>);
impl From<Arc<Base>> for Derived {
    fn from(base: Arc<Base>) -> Self {
        Self(base)
    }
}
impl AsRef<Arc<Base>> for Derived {
    fn as_ref(&self) -> &Arc<Base> {
        &self.0
    }
}
#[Injectable(constructor_from = Base)]
impl Derived {}
fn named_provider() -> nest_core::interfaces::NativeProvider {
    nest_core::interfaces::NativeProvider::value(
        InjectionToken::named("NAMED"),
        "named",
        Arc::new(42usize),
    )
}
#[Module(providers = [Derived, named_provider()])]
#[derive(Default)]
struct Root;

#[tokio::test]
async fn collection_lookup_follows_class_then_instance_and_rejects_unknown_values() {
    use nest_core::injector::{injector::Injector, module::HostCollection};
    let app = NestFactory::createApplicationContext(&Root::definition(), Default::default())
        .await
        .unwrap();
    let module = app
        .container()
        .getModuleByKey(&app.selectedModuleKey())
        .unwrap();
    let injector = Injector::new(app.container().clone());
    let instance = app
        .get(&InjectionToken::of::<Derived>(), None)
        .unwrap()
        .one()
        .unwrap();
    let context = ContextId::new();
    let result = injector
        .loadPerContextFromCollection(
            &instance,
            &module,
            HostCollection::Providers,
            &context,
            None,
        )
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&result, &instance));
    let value = app
        .get(&InjectionToken::named("NAMED"), None)
        .unwrap()
        .one()
        .unwrap();
    let by_identity = injector
        .loadPerContextFromCollection(&value, &module, HostCollection::Providers, &context, None)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&by_identity, &value));
    let unknown: nest_common::Instance = Arc::new(42usize);
    assert!(
        injector
            .loadPerContextFromCollection(
                &unknown,
                &module,
                HostCollection::Providers,
                &context,
                None
            )
            .await
            .is_err()
    );
}
#[tokio::test]
async fn inherited_constructor_keeps_optional_metadata() {
    let app = NestFactory::createApplicationContext(&Root::definition(), Default::default())
        .await
        .unwrap();
    let derived = app
        .get(&InjectionToken::of::<Derived>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Derived>()
        .unwrap();
    assert!(derived.0.0.is_none());
}

#[derive(Default)]
struct Listener {
    fail: bool,
    ready: Arc<Notify>,
    resume: Arc<Notify>,
    finished: Arc<Notify>,
    stops: AtomicUsize,
}
impl NativeTransport for Listener {
    fn start(&self, _: NestApplicationContext) -> StreamFuture {
        let (ready, resume, finished, fail) = (
            self.ready.clone(),
            self.resume.clone(),
            self.finished.clone(),
            self.fail,
        );
        Box::pin(async move {
            if fail {
                ready.notified().await;
                return Err("listener refused".into());
            }
            ready.notify_one();
            resume.notified().await;
            finished.notify_one();
            Ok(())
        })
    }
    fn stop(&self) -> StreamFuture {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}
#[tokio::test]
async fn hybrid_reports_failure_while_sibling_can_finish_or_close() {
    for resume in [true, false] {
        let app = NestFactory::create(
            &Root::definition(),
            Default::default(),
            Arc::new(MemoryHttpAdapter),
        )
        .await
        .unwrap();
        let slow = Arc::new(Listener::default());
        let bad = Arc::new(Listener {
            fail: true,
            ready: slow.ready.clone(),
            ..Default::default()
        });
        app.connectMicroserviceWithOptions("slow", slow.clone(), Default::default())
            .unwrap();
        app.connectMicroserviceWithOptions("bad", bad.clone(), Default::default())
            .unwrap();
        let result = timeout(LIMIT, app.startAllMicroservices())
            .await
            .unwrap()
            .unwrap_err();
        assert!(result.contains("listener refused"), "{result}");
        if resume {
            slow.resume.notify_one();
            timeout(LIMIT, slow.finished.notified()).await.unwrap();
        }
        timeout(LIMIT, app.close()).await.unwrap().unwrap();
        assert_eq!(slow.stops.load(Ordering::SeqCst), 1);
        assert_eq!(bad.stops.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn server_binding_and_adapter_handle_preserve_independent_identity() {
    let mut binding = HttpAdapterBinding::default();
    binding.setHttpServer(ServerControl::default());
    let server = binding.getHttpServer().unwrap();
    let options = NestFactoryOptions {
        routeConflictPolicy: Some(nest_common::RouteConflictPolicy::Error),
        routeResolutionStrategy: Some(nest_common::RouteResolutionStrategy::Specificity),
        ..Default::default()
    };
    let app = NestFactory::createWithAdapter(&Root::definition(), options, binding)
        .await
        .unwrap();
    assert_eq!(
        app.getConfig().getRouteConflictPolicy(),
        Some(nest_common::RouteConflictPolicy::Error)
    );
    assert_eq!(
        app.getConfig().getRouteResolutionStrategy(),
        Some(nest_common::RouteResolutionStrategy::Specificity)
    );
    assert!(Arc::ptr_eq(&server, &app.getUnderlyingHttpServer().unwrap()));
    assert!(Arc::ptr_eq(&server, &app.getHttpServer().unwrap()));
    let mut handle = app.httpAdapter();
    assert!(Arc::ptr_eq(&server, &handle.getHttpServer().unwrap()));
    handle.setHttpServer(Arc::new(91usize));
    assert_eq!(
        handle.getHttpServer().unwrap().downcast_ref::<usize>(),
        Some(&91)
    );
    assert!(Arc::ptr_eq(
        &server,
        &app.httpAdapter().getHttpServer().unwrap()
    ));
    app.close().await.unwrap();
}

#[tokio::test]
async fn request_and_security_hooks_are_ordered_and_application_local() {
    let driver = Arc::new(MemoryHttpAdapter);
    let a = NestFactory::create(
        &Root::definition(),
        NestFactoryOptions::default(),
        driver.clone(),
    )
    .await
    .unwrap();
    let b = NestFactory::create(&Root::definition(), Default::default(), driver)
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let on_request = calls.clone();
    a.httpAdapter().setOnRequestHook(Some(Arc::new(move |_, _| {
        assert_eq!(on_request.fetch_add(1, Ordering::SeqCst), 0);
        Box::pin(async { Ok(()) })
    })));
    let on_security = calls.clone();
    a.httpAdapter()
        .registerSecurityHook(Arc::new(move |_, _| {
            assert_eq!(on_security.fetch_add(1, Ordering::SeqCst), 1);
            Box::pin(async { Err(nest_common::HttpError::new(403, "denied")) })
        }))
        .unwrap();
    a.httpAdapter()
        .enableCorsWithPrefix(Default::default(), Some("/api"))
        .unwrap();
    let mut req = HttpRequest::new("GET", "/api/anything");
    req.setHeader("host", "demo.test:4321");
    req.setHeader("origin", "https://example.test");
    assert_eq!(
        a.getHttpAdapter().getRequestHostname(&req).as_deref(),
        Some("demo.test")
    );
    assert_eq!(b.dispatch(req.clone()).await.unwrap().status, Some(404));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let res = a.dispatch(req).await.unwrap();
    assert_eq!(res.status, Some(403));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

mod shutdown {
    use super::*;
    use nest_core::{
        AbstractHttpAdapter, ApplicationConfig, NativeMicroservicesModule, NativeWebSocketAdapter,
        adapters::ResponseRef,
    };
    static ORDER: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
    fn record(event: &'static str) {
        ORDER.lock().unwrap().push(event);
    }
    fn done(event: &'static str) -> StreamFuture {
        record(event);
        Box::pin(async { Ok(()) })
    }
    #[derive(Default)]
    struct Lifecycle;
    #[Injectable]
    #[allow(non_snake_case)] // Exercise Nest's conventional lifecycle method names.
    impl Lifecycle {
        fn onModuleDestroy(&self) {
            record("destroy");
        }
        fn beforeApplicationShutdown(&self, _signal: Option<String>) {
            record("before shutdown");
        }
        fn onApplicationShutdown(&self, _signal: Option<String>) {
            record("shutdown");
        }
    }
    #[Module(providers = [Lifecycle])]
    #[derive(Default)]
    struct AppModule;
    struct Probe;
    impl NativeTransport for Probe {
        fn start(&self, _: NestApplicationContext) -> StreamFuture {
            done("start")
        }
        fn stop(&self) -> StreamFuture {
            done("stop")
        }
    }
    impl NativeMicroservicesModule for Probe {
        fn register(
            &self,
            _: NestApplicationContext,
            _: Arc<nest_common::NestApplicationOptions>,
        ) -> StreamFuture {
            done("register micro")
        }
        fn setupClients(&self, _: NestApplicationContext) -> StreamFuture {
            done("clients")
        }
        fn close(&self) -> StreamFuture {
            done("close micro")
        }
    }
    impl NativeWebSocketAdapter for Probe {
        fn rejectClients(&self) -> Result<(), String> {
            record("reject");
            Ok(())
        }
        fn register(
            &self,
            _: NestApplicationContext,
            _: Arc<ApplicationConfig>,
            _: Arc<dyn AbstractHttpAdapter>,
        ) -> StreamFuture {
            done("register ws")
        }
        fn acceptClients(&self) -> Result<(), String> {
            record("accept");
            Ok(())
        }
        fn close(&self) -> StreamFuture {
            done("close ws")
        }
    }
    impl AbstractHttpAdapter for Probe {
        fn initHttpServer(&self, _: &nest_common::NestApplicationOptions) {
            record("http server");
        }
        fn beforeClose(&self) -> StreamFuture {
            done("before close")
        }
        fn close(&self) -> StreamFuture {
            done("close http")
        }
        fn stream(
            &self,
            r: ResponseRef,
            b: nest_core::router::streaming_body::Readable,
            s: Option<u16>,
        ) -> StreamFuture {
            MemoryHttpAdapter.stream(r, b, s)
        }
        fn reply(
            &self,
            r: &ResponseRef,
            b: Option<nest_common::Instance>,
            s: Option<u16>,
        ) -> Result<(), String> {
            MemoryHttpAdapter.reply(r, b, s)
        }
        fn status(&self, r: &ResponseRef, s: u16) -> Result<(), String> {
            MemoryHttpAdapter.status(r, s)
        }
        fn end(&self, r: &ResponseRef) -> Result<(), String> {
            MemoryHttpAdapter.end(r)
        }
        fn redirect(&self, r: &ResponseRef, s: u16, u: &str) -> Result<(), String> {
            MemoryHttpAdapter.redirect(r, s, u)
        }
        fn setHeader(&self, r: &ResponseRef, n: &str, v: &str) -> Result<(), String> {
            MemoryHttpAdapter.setHeader(r, n, v)
        }
        fn appendHeader(&self, r: &ResponseRef, n: &str, v: &str) -> Result<(), String> {
            MemoryHttpAdapter.appendHeader(r, n, v)
        }
        fn isHeadersSent(&self, r: &ResponseRef) -> bool {
            MemoryHttpAdapter.isHeadersSent(r)
        }
    }
    #[tokio::test]
    async fn lifecycle_orders_adapters_modules_and_connected_services_once() {
        let mut options = NestFactoryOptions::default();
        options.moduleLoaders.microservices = Some(Arc::new(|| {
            Box::pin(async { Ok(Some(Arc::new(Probe) as Arc<dyn NativeMicroservicesModule>)) })
        }));
        let app = NestFactory::create(&AppModule::definition(), options, Arc::new(Probe))
            .await
            .unwrap();
        app.useWebSocketAdapter(Arc::new(Probe)).unwrap();
        app.connectMicroserviceWithOptions("worker", Arc::new(Probe), Default::default())
            .unwrap();
        app.init().await.unwrap();
        app.startAllMicroservices().await.unwrap();
        let (one, two) = tokio::join!(app.close(), app.close());
        one.unwrap();
        two.unwrap();
        assert_eq!(
            *ORDER.lock().unwrap(),
            [
                "http server",
                "reject",
                "register ws",
                "register micro",
                "clients",
                "accept",
                "start",
                "before close",
                "destroy",
                "before shutdown",
                "close ws",
                "close micro",
                "close http",
                "stop",
                "shutdown"
            ]
        );
    }
}

#[derive(Default)]
struct ScopedValue;
#[Injectable(scope = REQUEST)]
impl ScopedValue {}
#[derive(Default)]
#[Module(providers = [ScopedValue])]
struct ScopedRoot;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_entry_points_share_only_the_same_request() {
    use nest_core::injector::injector::{Injector, InjectorDependencyContext, ResolutionContext};
    let app = NestFactory::createApplicationContext(&ScopedRoot::definition(), Default::default())
        .await
        .unwrap();
    let module = app
        .container()
        .getModuleByKey(&app.selectedModuleKey())
        .unwrap();
    let injector = Injector::new(app.container().clone());
    let wrapper = module
        .getProviderByKey(&InjectionToken::of::<ScopedValue>())
        .unwrap();
    let a = ContextId::new();
    let b = ContextId::new();
    let resolution = ResolutionContext {
        contextId: a.clone(),
        inquirer: None,
        effectiveInquirerId: None,
    };
    assert!(Injector::isInContext(&wrapper, &resolution, None));
    tokio::try_join!(
        injector.loadProviderWithContext(&wrapper, &module, &resolution),
        injector.loadControllerWithContext(&wrapper, &module, &a),
        injector.loadMiddlewareWithContext(&wrapper, &module, &b, None),
        injector.loadInjectableWithContext(&wrapper, &module, &b, None),
    )
    .unwrap();
    let value = |id: &ContextId| {
        wrapper
            .getInstanceByContextId(id, None)
            .lock()
            .unwrap()
            .instance
            .clone()
            .unwrap()
    };
    let first = value(&a);
    assert!(!Arc::ptr_eq(&first, &value(&b)));
    assert!(Arc::ptr_eq(
        &first,
        &injector
            .resolveComponentHost(&wrapper, &module, &resolution)
            .await
            .unwrap()
    ));
    let missing = InjectorDependencyContext {
        index: Some(0),
        ..Default::default()
    };
    assert!(
        injector
            .resolveSingleParamWrapper(&wrapper, &module, None, &missing)
            .is_err()
    );
}

#[tokio::test]
async fn mounted_middleware_restores_path_and_distinguishes_exact_matches() {
    let app = NestFactory::create(
        &Root::definition(),
        Default::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let paths = Arc::new(std::sync::Mutex::new(Vec::new()));
    let local = paths.clone();
    app.useAt(
        "/api",
        Arc::new(move |req, _, next| {
            local.lock().unwrap().push(req.path.clone());
            next()
        }),
    )
    .unwrap();
    let dynamic = paths.clone();
    app.useAt(
        "/api/:group",
        Arc::new(move |req, _, next| {
            assert_eq!(
                req.params["group"],
                nest_core::adapters::HttpValue::from("admin")
            );
            dynamic.lock().unwrap().push(req.path.clone());
            next()
        }),
    )
    .unwrap();
    let exact = paths.clone();
    app.httpAdapter().createMiddlewareFactory("ALL")(
        "/api$",
        Arc::new(move |req, _, next| {
            exact.lock().unwrap().push(format!("exact {}", req.path));
            next()
        }),
    )
    .unwrap();
    let original = paths.clone();
    app.r#use(Arc::new(move |req, _, next| {
        original.lock().unwrap().push(req.path.clone());
        next()
    }))
    .unwrap();
    for (mount, status) in [("api", 410), ("api/admin", 403), ("other", 418)] {
        app.httpAdapter()
            .setNotFoundHandler(
                Some(Arc::new(move |_, res| {
                    let mut result = res.lock().unwrap();
                    result.status = Some(status);
                    result.sent = true;
                    result.ended = true;
                    Box::pin(async { Ok(()) })
                })),
                Some(mount),
                &[],
            )
            .unwrap();
    }
    for (path, status) in [
        ("/api", 410),
        ("/api/admin/x", 403),
        ("/other/x", 418),
        ("/other2", 404),
    ] {
        assert_eq!(
            app.dispatch(HttpRequest::new("GET", path))
                .await
                .unwrap()
                .status,
            Some(status)
        );
    }
    assert_eq!(
        *paths.lock().unwrap(),
        [
            "/",
            "exact /api",
            "/api",
            "/admin/x",
            "/x",
            "/api/admin/x",
            "/other/x",
            "/other2"
        ]
    );
    app.httpAdapter()
        .setNotFoundHandler(None, Some("api/admin"), &[])
        .unwrap();
    assert_eq!(
        app.dispatch(HttpRequest::new("GET", "/api/admin/x"))
            .await
            .unwrap()
            .status,
        Some(410)
    );
}

#[tokio::test]
async fn deferred_response_appends_one_final_chunk_after_the_source() {
    use nest_core::adapters::{DeferredHttpBody, HttpValue, ResponseRef};
    use nest_core::router::streaming_body::{StreamingBody, openStreamingBody, toReadable};
    let app = NestFactory::createHttp(&Root::definition(), Default::default())
        .await
        .unwrap();
    let body = StreamingBody::fromValues(vec![HttpValue::from("second")]);
    let readable = toReadable(openStreamingBody(&body).unwrap(), b"first".to_vec());
    let response = ResponseRef::default();
    app.getHttpAdapter()
        .stream(response.clone(), readable, Some(200))
        .await
        .unwrap();
    let value = response.lock().unwrap().body.clone().unwrap();
    let (mut stream, _, _) = value
        .downcast_ref::<DeferredHttpBody>()
        .unwrap()
        .take()
        .unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), b"first");
    app.httpAdapter().end(&response, Some("last")).unwrap();
    assert!(app.httpAdapter().end(&response, Some("duplicate")).is_err());
    for chunk in ["second", "last"] {
        assert_eq!(stream.next().await.unwrap().unwrap(), chunk.as_bytes());
    }
    assert!(stream.next().await.unwrap().is_none());
}

#[tokio::test]
async fn cors_registrations_keep_order_and_version_misses_continue() {
    use nest_core::application_config::{VersioningOptions, VersioningType};
    let app = NestFactory::create(
        &Root::definition(),
        Default::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let order = Arc::new(std::sync::Mutex::new(Vec::new()));
    for id in [1, 2] {
        let calls = order.clone();
        app.enableCorsWithDelegate(Arc::new(move |_| {
            calls.lock().unwrap().push(id);
            Ok(Default::default())
        }))
        .unwrap();
    }
    let calls = order.clone();
    let filter = app.httpAdapter().applyVersionFilter(
        Arc::new(move |_, _, next| {
            calls.lock().unwrap().push(3);
            next()
        }),
        vec![None, Some("2".into())],
        VersioningOptions {
            strategy: VersioningType::custom(|req| req.headerValues("version").cloned().collect()),
            ..Default::default()
        },
    );
    app.r#use(filter).unwrap();
    for version in [None, Some("1"), Some("2")] {
        let mut req = HttpRequest::new("GET", "/missing");
        if let Some(v) = version {
            req.setHeader("version", v);
        }
        assert_eq!(app.dispatch(req).await.unwrap().status, Some(404));
    }
    app.disableCors();
    app.dispatch(HttpRequest::new("GET", "/missing"))
        .await
        .unwrap();
    assert_eq!(*order.lock().unwrap(), [1, 2, 1, 2, 1, 2, 3]);
}

#[tokio::test]
async fn stream_end_rejects_late_writes_after_cancel_or_eof() {
    use nest_core::router::streaming_body::{StreamingBody, openStreamingBody, toReadable};
    for consume in [false, true] {
        let body = StreamingBody::fromValues(vec![]);
        let mut reader = toReadable(openStreamingBody(&body).unwrap(), b"body".to_vec());
        let writer = reader.endHandle();
        if consume {
            reader.next().await.unwrap();
            assert!(reader.next().await.unwrap().is_none());
            assert!(writer.send(vec![1]).is_err());
        }
        drop(reader);
        assert!(writer.send(vec![2]).is_err());
    }
}

mod concurrent_requests {
    use super::*;
    use nest_core::{
        Controller,
        application_config::{ExcludeRouteMetadata, GlobalPrefixOptions},
    };
    use std::collections::HashSet;
    static CREATED: AtomicUsize = AtomicUsize::new(0);

    struct PerRequest(usize);
    #[Injectable(scope = REQUEST)]
    impl PerRequest {
        #[Inject]
        async fn new() -> Self {
            let id = CREATED.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Self(id)
        }
    }

    #[derive(Default)]
    struct Routes;
    #[Controller("probe")]
    impl Routes {
        #[Get("live")]
        fn live(&self) -> String {
            "live".into()
        }
        #[Post("live")]
        fn update(&self) -> String {
            "updated".into()
        }
        #[Get("other")]
        fn other(&self) -> String {
            "other".into()
        }
    }

    #[derive(Default)]
    #[Module(providers = [PerRequest], controllers = [Routes])]
    struct App;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_consumers_share_a_single_generation_per_request() {
        const REQUESTS: usize = 32;
        const CONSUMERS: usize = 8;
        let app = NestFactory::createApplicationContext(&App::definition(), Default::default())
            .await
            .unwrap();
        let gate = Arc::new(tokio::sync::Barrier::new(REQUESTS * CONSUMERS));
        let mut tasks = tokio::task::JoinSet::new();
        let contexts: Vec<_> = (0..REQUESTS).map(|_| ContextId::new()).collect();
        for (index, context) in contexts.iter().enumerate() {
            for _ in 0..CONSUMERS {
                let app = app.clone();
                let context = context.clone();
                let gate = gate.clone();
                tasks.spawn(async move {
                    gate.wait().await;
                    let value = app
                        .resolve(&InjectionToken::of::<PerRequest>(), Some(context), None)
                        .await
                        .unwrap()
                        .one()
                        .unwrap()
                        .downcast::<PerRequest>()
                        .unwrap();
                    (index, value)
                });
            }
        }
        let mut owners: Vec<Option<Arc<PerRequest>>> = vec![None; REQUESTS];
        timeout(Duration::from_secs(20), async {
            while let Some(result) = tasks.join_next().await {
                let (index, value) = result.unwrap();
                let first = owners[index].get_or_insert_with(|| value.clone());
                assert!(Arc::ptr_eq(first, &value));
            }
        })
        .await
        .expect("unsettled scoped load");
        assert_eq!(CREATED.load(Ordering::SeqCst), REQUESTS);
        assert_eq!(
            owners
                .iter()
                .flatten()
                .map(|o| o.0)
                .collect::<HashSet<_>>()
                .len(),
            REQUESTS
        );
        let weak = Arc::downgrade(owners[0].as_ref().unwrap());
        drop(owners);
        drop(contexts);
        assert!(
            weak.upgrade().is_none(),
            "request retained after all consumers exited"
        );
        app.close(None).await.unwrap();
    }

    #[tokio::test]
    async fn prefix_exclusions_follow_method_and_cors_covers_root_and_mounted_routes() {
        let app = NestFactory::create(
            &App::definition(),
            Default::default(),
            Arc::new(MemoryHttpAdapter),
        )
        .await
        .unwrap();
        app.setGlobalPrefixWithOptions(
            "old",
            GlobalPrefixOptions {
                exclude: vec![ExcludeRouteMetadata {
                    path: "probe/live".into(),
                    method: Some("GET".into()),
                }],
            },
        )
        .setGlobalPrefix("v1");
        app.httpAdapter()
            .enableCorsWithPrefix(Default::default(), Some("/v1"))
            .unwrap();
        for (method, path, status) in [
            ("GET", "/probe/live", 200),
            ("POST", "/probe/live", 404),
            ("POST", "/v1/probe/live", 201),
            ("GET", "/v1/probe/live", 404),
            ("GET", "/v1/probe/other", 200),
            ("GET", "/old/probe/other", 404),
        ] {
            let mut request = HttpRequest::new(method, path);
            request.setHeader("origin", "https://demo.test");
            let res = app.dispatch(request).await.unwrap();
            assert_eq!(res.status, Some(status), "{method} {path}");
            assert_eq!(
                res.headers.get("access-control-allow-origin").unwrap(),
                &["*"]
            );
        }
        app.close().await.unwrap();
    }
}
