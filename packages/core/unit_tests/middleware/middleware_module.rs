use crate::{
    Controller, Injectable, Module, NestFactory, NestFactoryOptions,
    adapters::{AbstractHttpAdapter, HttpRequest, HttpValue, MemoryHttpAdapter, ResponseRef},
    application_config::{VersioningOptions, VersioningType},
    injector::module_ref::ModuleRef,
    interfaces::NativeModule,
    middleware::{
        Middleware, MiddlewareBuilder, MiddlewareEntry, MiddlewareFuture, MiddlewareNext,
        NestMiddleware, NestModule, RouteInfo, middleware_module::MiddlewareModule,
    },
    unit_tests::support::executor::block_on,
};
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
};
#[derive(Default)]
#[Injectable]
struct SharedCount(AtomicUsize);
struct ScopedMiddleware {
    request: Arc<HttpRequest>,
    shared: Arc<SharedCount>,
}
#[Injectable(scope = REQUEST)]
impl ScopedMiddleware {
    #[Inject]
    fn new(#[Inject("REQUEST")] request: Arc<HttpRequest>, shared: Arc<SharedCount>) -> Self {
        Self { request, shared }
    }
}
impl NestMiddleware for ScopedMiddleware {
    fn r#use(
        self: Arc<Self>,
        request: Arc<HttpRequest>,
        response: ResponseRef,
        next: MiddlewareNext,
    ) -> MiddlewareFuture {
        Box::pin(async move {
            assert!(Arc::ptr_eq(&self.request, &request));
            self.shared.0.fetch_add(1, Ordering::SeqCst);
            MemoryHttpAdapter
                .setHeader(&response, "x-di-path", &self.request.path)
                .map_err(crate::exceptions::base_exception_filter::HttpError::Unknown)?;
            next().await
        })
    }
}
#[derive(Default)]
struct ControllerImpl;
#[Controller("users")]
impl ControllerImpl {
    #[Get(":id")]
    fn find(&self, #[Param("id")] id: String) -> String {
        id
    }
}
#[Module(middleware = true, providers=[SharedCount,ScopedMiddleware], controllers=[ControllerImpl])]
#[derive(Default)]
struct AppModule;
impl NestModule for AppModule {
    fn configure(&self, consumer: &mut MiddlewareBuilder, module: ModuleRef) -> Result<(), String> {
        let first: Middleware = Arc::new(|_, res, next| {
            Box::pin(async move {
                MemoryHttpAdapter
                    .setHeader(&res, "x-first", "yes")
                    .map_err(crate::exceptions::base_exception_filter::HttpError::Unknown)?;
                next().await
            })
        });
        let last: Middleware = Arc::new(|_, res, next| {
            Box::pin(async move {
                assert!(res.lock().unwrap().headers.contains_key("x-di-path"));
                next().await
            })
        });
        consumer
            .applyEntries(vec![
                first.into(),
                MiddlewareEntry::di::<ScopedMiddleware>(module.clone()),
                MiddlewareEntry::di::<ScopedMiddleware>(module),
                last.into(),
            ])
            .forRoutes(vec![RouteInfo::new("/users", None)])
            .map(|_| ())
    }
}
#[test]
fn module_macro_configures_di_middleware_once_and_uses_request_scope() {
    let app = block_on(NestFactory::create(
        &AppModule::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    app.setGlobalPrefix("api");
    block_on(app.init()).unwrap();
    block_on(app.init()).unwrap();
    let gate = Arc::new(Barrier::new(8));
    std::thread::scope(|s| {
        for i in 0..8 {
            let app = app.clone();
            let gate = gate.clone();
            s.spawn(move || {
                let path = format!("/api/users/{i}");
                gate.wait();
                let r = block_on(app.dispatch(HttpRequest::new("GET", &path))).unwrap();
                assert_eq!(r.status, Some(200));
                assert_eq!(r.headers["x-di-path"], [path]);
                assert_eq!(r.headers["x-first"], ["yes"]);
            });
        }
    });
    let count = app
        .getApplicationContext()
        .get(
            &crate::injector::instance_wrapper::InjectionToken::of::<SharedCount>(),
            None,
        )
        .unwrap()
        .one()
        .unwrap()
        .downcast::<SharedCount>()
        .unwrap();
    assert_eq!(count.0.load(Ordering::SeqCst), 8);
}
#[test]
fn config_is_built_from_scanned_module_and_not_published_until_commit() {
    let app = block_on(NestFactory::create(
        &AppModule::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let middleware = MiddlewareModule::new();
    let configs = middleware
        .loadMiddlewareConfiguration(app.getApplicationContext().container())
        .unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].1.len(), 1);
    assert!(middleware.container.getConfigs().is_empty());
    middleware
        .container
        .replaceGeneratedConfigurations(configs.clone());
    middleware.container.replaceGeneratedConfigurations(configs);
    assert_eq!(middleware.container.getConfigs().len(), 1);
}
#[derive(Default)]
#[Module(middleware)]
struct BadConfig;
impl NestModule for BadConfig {
    fn configure(
        &self,
        consumer: &mut MiddlewareBuilder,
        _module: ModuleRef,
    ) -> Result<(), String> {
        let m: Middleware = Arc::new(|_, _, next| next());
        consumer
            .apply(vec![m])
            .forRoutes(vec![RouteInfo::new("/", None)])?;
        Err("configuration failed".into())
    }
}
#[test]
fn configure_failure_aborts_without_partial_registry_and_can_retry() {
    let app = block_on(NestFactory::create(
        &BadConfig::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let middleware = MiddlewareModule::new();
    assert_eq!(
        middleware
            .loadMiddlewareConfiguration(app.getApplicationContext().container())
            .err()
            .as_deref(),
        Some("configuration failed")
    );
    assert!(middleware.container.getConfigs().is_empty());
    assert_eq!(
        block_on(app.init()).err().as_deref(),
        Some("configuration failed")
    );
    assert_eq!(
        block_on(app.init()).err().as_deref(),
        Some("configuration failed")
    );
}
#[derive(Default)]
#[Module(middleware = true)]
struct ShortCircuitModule;
impl NestModule for ShortCircuitModule {
    fn configure(&self, consumer: &mut MiddlewareBuilder, module: ModuleRef) -> Result<(), String> {
        let m: Middleware = Arc::new(|_, res, _| {
            Box::pin(async move {
                MemoryHttpAdapter
                    .reply(&res, Some(Arc::new(HttpValue::from("stop"))), Some(202))
                    .map_err(crate::exceptions::base_exception_filter::HttpError::Unknown)
            })
        });
        // The provider is intentionally unregistered: later DI middleware must never resolve.
        consumer
            .applyEntries(vec![
                m.into(),
                MiddlewareEntry::di::<ScopedMiddleware>(module),
            ])
            .forRoutes(vec![RouteInfo::new("/early", None)])
            .map(|_| ())
    }
}
#[test]
fn middleware_short_circuit_does_not_resolve_later_class() {
    let app = block_on(NestFactory::create(
        &ShortCircuitModule::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let response = block_on(app.dispatch(HttpRequest::new("GET", "/early"))).unwrap();
    assert_eq!(response.status, Some(202));
}
#[test]
fn router_and_middleware_share_media_type_version_matcher() {
    let app = block_on(NestFactory::create(
        &AppModule::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    app.getConfig().enableVersioning(VersioningOptions {
        strategy: VersioningType::MediaType("v=".into()),
        defaultVersion: vec!["2".into()],
    });
    let mut req = HttpRequest::new("GET", "/users/42");
    req.setHeader("Accept", r#"text/html, application/json;v="2""#);
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(res.status, Some(200));
    assert_eq!(res.headers["x-di-path"], ["/users/42"]);
}

#[test]
fn unpolled_middleware_next_does_not_consume_or_execute_continuation() {
    let mut builder = MiddlewareBuilder::new();
    let runs = Arc::new(AtomicUsize::new(0));
    let first: Middleware = Arc::new(|_, _, next| {
        Box::pin(async move {
            drop(next());
            next().await?;
            assert!(next().await.is_err());
            Ok(())
        })
    });
    let second: Middleware = Arc::new({
        let runs = runs.clone();
        move |_, _, next| {
            runs.fetch_add(1, Ordering::SeqCst);
            next()
        }
    });
    builder
        .apply(vec![first, second])
        .forRoutes(vec![RouteInfo::new("/x", None)])
        .unwrap();
    let middleware = MiddlewareModule::new();
    middleware.registerMiddleware("root", builder.build());
    let target: MiddlewareNext = Arc::new(|| Box::pin(async { Ok(()) }));
    block_on(middleware.registerRouteMiddleware(
        Arc::new(HttpRequest::new("GET", "/x")),
        crate::router::router_execution_context::RouterExecutionContext::emptyResponse(),
        target,
    ))
    .unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[derive(Default)]
struct OtherController;
#[Controller("other")]
impl OtherController {
    #[Get]
    fn other(&self) -> String {
        "other".into()
    }
}
#[Module(middleware = true, controllers=[ControllerImpl,OtherController])]
#[derive(Default)]
struct ControllerTargetApp;
impl NestModule for ControllerTargetApp {
    fn configure(&self, consumer: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
        use crate::middleware::{MiddlewareTarget, controller};
        let mark = |name: &'static str| -> Middleware {
            Arc::new(move |_, res, next| {
                Box::pin(async move {
                    MemoryHttpAdapter
                        .appendHeader(&res, name, "yes")
                        .map_err(crate::exceptions::base_exception_filter::HttpError::Unknown)?;
                    next().await
                })
            })
        };
        assert!(consumer.getHttpAdapter().is_some());
        consumer
            .apply(mark("x-target"))
            .forRoutes(controller::<ControllerImpl>().and("/unrelated"))?
            .apply(vec![mark("x-rest")])
            .exclude(controller::<ControllerImpl>())
            .forRoutes("*")
            .map(|_| ())
    }
}
#[tokio::test]
async fn controller_targets_follow_prefix_version_and_http_method() {
    let app = NestFactory::create(
        &ControllerTargetApp::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    app.setGlobalPrefix("api");
    app.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec!["1".into(), "2".into()],
    });
    let detached = MiddlewareModule::new();
    let entries = detached
        .loadMiddlewareConfiguration(app.getApplicationContext().container())
        .unwrap();
    assert_eq!(entries[0].1.len(), 2);
    assert!(detached.container.getConfigs().is_empty());
    app.init().await.unwrap();
    for (verb, path, matched) in [
        ("GET", "/api/v1/users/1", true),
        ("GET", "/api/v2/users/2", true),
        ("GET", "/api/v2/other", false),
        ("POST", "/api/v2/users/2", false),
    ] {
        let res = app.dispatch(HttpRequest::new(verb, path)).await.unwrap();
        if verb == "GET" {
            assert_eq!(res.status, Some(200), "{path}");
        }
        assert_eq!(
            res.headers.contains_key("x-target"),
            matched,
            "{verb} {path}"
        );
        assert_eq!(
            res.headers.contains_key("x-rest"),
            !matched,
            "{verb} {path}"
        );
        if matched {
            assert_eq!(res.headers["x-target"], ["yes"]);
        }
    }
}
#[test]
fn unknown_controller_never_publishes_a_partial_configuration() {
    let mut builder = MiddlewareBuilder::new();
    let mw: Middleware = Arc::new(|_, _, next| next());
    let err = builder
        .apply(vec![mw])
        .exclude(crate::middleware::controller::<ControllerImpl>())
        .forRoutes("*")
        .err()
        .unwrap();
    assert!(err.contains("ControllerImpl"));
    assert!(builder.build().is_empty());
}

#[tokio::test]
async fn preview_keeps_entries_declared_before_configuration_error() {
    crate::inspector::initialize_on_preview_allowlist::InitializeOnPreviewAllowlist::add(
        std::any::TypeId::of::<BadConfig>(),
    );
    let mut options = NestFactoryOptions::default();
    options.context.preview = true;
    let app = NestFactory::create(
        &BadConfig::definition(),
        options,
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let mw = MiddlewareModule::new();
    let configs = mw
        .loadMiddlewareConfiguration(app.getApplicationContext().container())
        .unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].1.len(), 1);
    assert!(mw.container.getConfigs().is_empty());
}

#[tokio::test]
async fn global_modules_precede_root_and_equal_distance_preserves_discovery() {
    use crate::Global;
    #[Global]
    #[Module(middleware)]
    #[derive(Default)]
    struct GlobalLayer;
    #[Module(middleware)]
    #[derive(Default)]
    struct LeftLayer;
    #[Module(middleware)]
    #[derive(Default)]
    struct RightLayer;
    #[Module(middleware,imports=[LeftLayer,GlobalLayer,RightLayer])]
    #[derive(Default)]
    struct RootLayer;
    macro_rules! layer {
        ($ty:ident) => {
            impl NestModule for $ty {
                fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
                    let m: Middleware = Arc::new(|_, _, next| next());
                    b.apply(vec![m]).forRoutes(stringify!($ty)).map(|_| ())
                }
            }
        };
    }
    layer!(RootLayer);
    layer!(LeftLayer);
    layer!(RightLayer);
    layer!(GlobalLayer);
    let app = NestFactory::create(
        &RootLayer::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let ctx = app.getApplicationContext();
    let container = ctx.container();
    let configs = MiddlewareModule::new()
        .loadMiddlewareConfiguration(container)
        .unwrap();
    let mut names = vec![];
    for (_, entries) in &configs {
        assert_eq!(entries.len(), 1);
        names.push(entries[0].forRoutes[0].routeInfo().path.as_str());
    }
    assert_eq!(
        names,
        ["/GlobalLayer", "/RootLayer", "/LeftLayer", "/RightLayer"]
    );
}

#[test]
fn publication_merges_module_keys_and_keeps_in_flight_snapshot() {
    let module = MiddlewareModule::new();
    let config = |path: &str| {
        let mut b = MiddlewareBuilder::new();
        b.apply(vec![]).forRoutes(path).unwrap();
        b.build()
    };
    module.registerMiddleware("child", config("/manual"));
    let before = module.container.snapshot();
    let order = [("global".to_owned(), 0), ("child".to_owned(), 1)]
        .into_iter()
        .collect();
    module.container.publish(
        vec![
            ("global".into(), config("/first").into()),
            ("child".into(), config("/generated").into()),
        ],
        order,
    );
    let after = module.container.snapshot();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].forRoutes[0].routeInfo().path, "/manual");
    assert!(Arc::ptr_eq(&after, &module.container.snapshot()));
    assert_eq!(module.container.getConfigurations().len(), 2);
    assert_eq!(
        after
            .iter()
            .map(|c| c.forRoutes[0].routeInfo().path.as_str())
            .collect::<Vec<_>>(),
        ["/first", "/manual", "/generated"]
    );
    module.registerMiddleware("global", config("/added"));
    assert_eq!(module.container.snapshot().len(), 4);
    assert_eq!(after.len(), 3);
}

#[tokio::test]
async fn mapper_reads_the_current_graph_and_real_controller_paths() {
    use crate::middleware::routes_mapper::RoutesMapper;
    let app = NestFactory::create(
        &ControllerTargetApp::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let c = app.getApplicationContext().container();
    let bound = RoutesMapper::new(c, c.applicationConfig());
    let hosts = RoutesMapper
        .getHostModulesOfController::<ControllerImpl>(c)
        .unwrap();
    assert_eq!(hosts.len(), 1);
    assert_eq!(
        bound
            .getHostModulesOfController::<ControllerImpl>()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        bound.getRoutePath::<ControllerImpl>().unwrap(),
        RoutesMapper.getRoutePath::<ControllerImpl>(c).unwrap()
    );
    assert_eq!(
        bound.getModulePath(&hosts[0]).unwrap(),
        RoutesMapper.getModulePath(c, &hosts[0]).unwrap()
    );
    assert!(
        RoutesMapper
            .getModulePath(c, &hosts[0])
            .unwrap()
            .iter()
            .all(|p| p.is_empty() || p == "/")
    );
    let paths = RoutesMapper
        .getRoutePath::<ControllerImpl>(c)
        .unwrap()
        .unwrap();
    assert_eq!(paths[0].trim_matches('/'), "users");
    let other = NestFactory::create(
        &BadConfig::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    assert!(
        RoutesMapper
            .getRoutePath::<ControllerImpl>(other.getApplicationContext().container())
            .unwrap()
            .is_none()
    );
}

#[test]
fn middleware_filter_warnings_are_scoped_to_each_application() {
    use crate::injector::container::NestContainer;
    for _ in 0..2 {
        let logged = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = logged.clone();
        let mut options = crate::injector::container::ContextOptions::default();
        options.logger.sink = Some(Arc::new(move |message| {
            sink.lock().unwrap().push(message.to_string())
        }));
        let c = NestContainer::new(None, options);
        for _ in 0..2 {
            MiddlewareModule::warnAboutFilterClasses::<ScopedMiddleware>(
                &c,
                vec!["ErrorFilter".into()],
            );
        }
        assert_eq!(c.warnedMiddlewareFilters.lock().unwrap().len(), 1);
        let messages = logged.lock().unwrap();
        assert_eq!(messages.len(), 1);
        assert!(messages[0].starts_with("[WARN]") && messages[0].contains("ErrorFilter"));
    }
}

static CREATED: AtomicUsize = AtomicUsize::new(0);
struct BootstrapMiddleware;
#[Injectable]
impl BootstrapMiddleware {
    #[Inject]
    fn new() -> Self {
        CREATED.fetch_add(1, Ordering::SeqCst);
        Self
    }
}
impl NestMiddleware for BootstrapMiddleware {
    fn r#use(
        self: Arc<Self>,
        _: Arc<HttpRequest>,
        res: ResponseRef,
        next: MiddlewareNext,
    ) -> MiddlewareFuture {
        Box::pin(async move {
            MemoryHttpAdapter.setHeader(&res, "x-boot", "yes").unwrap();
            next().await
        })
    }
}
#[derive(Default)]
#[Module(middleware,providers=[SharedCount],controllers=[ControllerImpl])]
struct ClassApp;
impl NestModule for ClassApp {
    fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
        b.applyClass::<BootstrapMiddleware>()?
            .exclude("/skip")
            .forRoutes("wrapped")?;
        b.applyClass::<BootstrapMiddleware>()?
            .forRoutes("users")?
            .applyClass::<BootstrapMiddleware>()?
            .forRoutes("other")?
            .applyClass::<ScopedMiddleware>()?
            .forRoutes("users")?;
        Ok(())
    }
}
#[tokio::test]
async fn classes_bootstrap_once_and_resolve_request_scope_without_provider_registration() {
    let app = NestFactory::create(
        &ClassApp::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    assert_eq!(CREATED.load(Ordering::SeqCst), 0);
    app.init().await.unwrap();
    assert_eq!(CREATED.load(Ordering::SeqCst), 2);
    for url in ["/users/101", "/users/102"] {
        let res = app.dispatch(HttpRequest::new("GET", url)).await.unwrap();
        assert_eq!(res.status, Some(200));
        assert_eq!(res.headers["x-di-path"], [url]);
        assert_eq!(res.headers["x-boot"], ["yes"]);
    }
    assert_eq!(CREATED.load(Ordering::SeqCst), 2);
    let mw = MiddlewareModule::new();
    let configs = mw
        .loadMiddlewareConfiguration(app.getApplicationContext().container())
        .unwrap();
    let key = configs[0].0.clone();
    mw.container.replaceGeneratedConfigurations(configs);
    assert_eq!(mw.container.getMiddlewareWrappers(&key).len(), 3);
}
#[derive(Default)]
#[Module(middleware)]
struct MissingDependencyApp;
impl NestModule for MissingDependencyApp {
    fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
        b.applyClass::<ScopedMiddleware>()?.forRoutes("users")?;
        Ok(())
    }
}
#[tokio::test]
async fn class_dependency_failure_prevents_route_publication() {
    let app = NestFactory::create(
        &MissingDependencyApp::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let err = app
        .init()
        .await
        .err()
        .expect("missing SharedCount must fail at bootstrap");
    assert!(
        err.contains("SharedCount") || err.contains("ScopedMiddleware"),
        "{err}"
    );
}

#[tokio::test]
async fn async_modules_configure_concurrently_but_mount_in_discovery_order() {
    use crate::AsyncNestModule;
    static GATE: std::sync::OnceLock<tokio::sync::Barrier> = std::sync::OnceLock::new();
    static FINISHED: AtomicUsize = AtomicUsize::new(0);
    #[derive(Default)]
    #[Module(middleware = async)]
    struct Slow;
    #[derive(Default)]
    #[Module(middleware = async)]
    struct Fast;
    #[derive(Default)]
    #[Module(imports=[Slow,Fast])]
    struct Root;
    impl AsyncNestModule for Slow {
        async fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
            GATE.get_or_init(|| tokio::sync::Barrier::new(2))
                .wait()
                .await;
            while FINISHED.load(Ordering::Acquire) == 0 {
                tokio::task::yield_now().await;
            }
            let m: Middleware = Arc::new(|_, _, next| next());
            b.apply(m).forRoutes("/slow")?;
            Ok(())
        }
    }
    impl AsyncNestModule for Fast {
        async fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
            GATE.get_or_init(|| tokio::sync::Barrier::new(2))
                .wait()
                .await;
            let m: Middleware = Arc::new(|_, _, next| next());
            b.apply(m).forRoutes("/fast")?;
            FINISHED.store(1, Ordering::Release);
            Ok(())
        }
    }
    let app = NestFactory::create(
        &Root::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let c = app.getApplicationContext().container();
    let module = MiddlewareModule::new();
    assert!(module.loadMiddlewareConfiguration(c).is_err());
    let configs = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        module.loadMiddlewareConfigurationAsync(c),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        configs
            .iter()
            .map(|(_, entries)| entries[0].forRoutes[0].routeInfo().path.as_str())
            .collect::<Vec<_>>(),
        ["/slow", "/fast"]
    );
}
#[tokio::test]
async fn async_failure_on_refresh_keeps_published_middleware_and_graph() {
    static FAIL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    #[derive(Default)]
    #[Module(middleware = async,providers=[SharedCount],controllers=[ControllerImpl])]
    struct Refresh;
    impl crate::AsyncNestModule for Refresh {
        async fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
            b.applyClass::<ScopedMiddleware>()?.forRoutes("users")?;
            tokio::task::yield_now().await;
            if FAIL.load(Ordering::Acquire) {
                return Err("async failure".into());
            }
            let m: Middleware = Arc::new(|_, _, next| next());
            b.apply(m).forRoutes(
                RouteInfo::new("health", Some("GET")).withVersion(vec![Some("2".into())]),
            )?;
            Ok(())
        }
    }
    let mut options = NestFactoryOptions::default();
    options.context.snapshot = true;
    let app = NestFactory::create(&Refresh::definition(), options, Arc::new(MemoryHttpAdapter))
        .await
        .unwrap();
    app.init().await.unwrap();
    let graph = app.getApplicationContext().container().serializedGraph();
    let inspect = || {
        let snapshot = graph.toJSON();
        let entries = snapshot
            .entrypoints
            .values()
            .flatten()
            .filter(|e| e.kind == "middleware")
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 2);
        assert!(
            entries
                .iter()
                .all(|e| e.methodName == "use" && snapshot.nodes.contains_key(&e.classNodeId))
        );
        assert!(entries.iter().any(|e| e.key == "/health"));
        assert!(entries.iter().any(|e| e.key == "/users"));
        assert_eq!(
            snapshot
                .nodes
                .keys()
                .filter(|k| k.starts_with("middleware:"))
                .count(),
            2
        );
        snapshot
    };
    inspect();
    app.refreshRoutes().await.unwrap();
    let before = inspect();
    FAIL.store(true, Ordering::Release);
    assert_eq!(app.refreshRoutes().await.unwrap_err(), "async failure");
    assert_eq!(before, inspect());
    let res = app
        .dispatch(HttpRequest::new("GET", "/users/7"))
        .await
        .unwrap();
    assert_eq!(res.headers["x-di-path"], ["/users/7"]);
}

#[test]
fn callback_wrappers_keep_identity_within_one_module_until_refresh() {
    let module = MiddlewareModule::new();
    let m: Middleware = Arc::new(|_, _, next| next());
    let mut builder = MiddlewareBuilder::new();
    builder.apply([m.clone(), m]).forRoutes("items").unwrap();
    module
        .container
        .replaceGeneratedConfigurations(vec![("A".into(), builder.build().into())]);
    let before = module.container.getMiddlewareCollection("A");
    let after = module.container.getMiddlewareCollection("A");
    assert_eq!(before.len(), 2);
    for (token, wrapper) in &before {
        assert!(Arc::ptr_eq(wrapper, &after[token]));
        assert_eq!(wrapper.host_name(), "A");
    }
    assert!(module.container.getMiddlewareCollection("B").is_empty());
    assert_eq!(
        module
            .container
            .getMiddlewareConfigurations("A")
            .unwrap()
            .len(),
        1
    );
    module.container.replaceGeneratedConfigurations(vec![]);
    assert!(module.container.getMiddlewareCollection("A").is_empty());
    assert_eq!(before.len(), 2);
}

#[tokio::test]
async fn instance_filters_handle_own_errors_in_reverse_order_only() {
    use crate::exceptions::base_exception_filter::HttpError;
    use crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata;
    #[derive(Default)]
    #[Module(middleware)]
    struct FilterApp;
    impl NestModule for FilterApp {
        fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
            let filter = |code: u16| ExceptionFilterMetadata {
                statuses: vec![500],
                func: Arc::new(move |_, _, res| {
                    Box::pin(async move {
                        MemoryHttpAdapter.reply(&res, None, Some(code))?;
                        Ok(true)
                    })
                }),
            };
            let fail: Middleware = Arc::new(|_, _, _| {
                Box::pin(async { Err(HttpError::Unknown("middleware failure".into())) })
            });
            let pass: Middleware = Arc::new(|_, _, next| next());
            b.apply(fail.clone())
                .useFilters([filter(410), filter(418)])
                .forRoutes("own")?
                .apply(pass)
                .useFilters([filter(409)])
                .forRoutes("later")?
                .apply(fail)
                .forRoutes("later")?;
            Ok(())
        }
    }
    let app = NestFactory::create(
        &FilterApp::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    for (path, status) in [("/own", 418), ("/later", 500)] {
        let res = app.dispatch(HttpRequest::new("GET", path)).await.unwrap();
        assert_eq!(res.status, Some(status), "{path}");
    }
}

#[tokio::test]
async fn slow_configure_can_await_another_modules_middleware_constructor() {
    static READY: tokio::sync::Notify = tokio::sync::Notify::const_new();
    struct Ready;
    #[Injectable]
    impl Ready {
        #[Inject]
        fn new() -> Self {
            READY.notify_one();
            Self
        }
    }
    impl NestMiddleware for Ready {
        fn r#use(
            self: Arc<Self>,
            _: Arc<HttpRequest>,
            _: ResponseRef,
            next: MiddlewareNext,
        ) -> MiddlewareFuture {
            next()
        }
    }
    #[derive(Default)]
    #[Module(middleware)]
    struct Producer;
    impl NestModule for Producer {
        fn configure(&self, b: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
            b.applyClass::<Ready>()?.forRoutes("*")?;
            Ok(())
        }
    }
    #[derive(Default)]
    #[Module(middleware = async,imports=[Producer])]
    struct Consumer;
    impl crate::AsyncNestModule for Consumer {
        async fn configure(&self, _: &mut MiddlewareBuilder, _: ModuleRef) -> Result<(), String> {
            tokio::time::timeout(std::time::Duration::from_secs(2), READY.notified())
                .await
                .map_err(|_| "DI waited on unrelated module".to_owned())
        }
    }
    let app = NestFactory::create(
        &Consumer::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    app.init().await.unwrap();
}

#[test]
fn reinserting_a_configuration_preserves_its_set_identity() {
    let registry = MiddlewareModule::new();
    let m: Middleware = Arc::new(|_, _, next| next());
    let mut b = MiddlewareBuilder::new();
    b.apply(m.clone()).forRoutes("items").unwrap();
    registry.registerMiddleware("first", b.build());
    registry.registerMiddleware("first", b.build());
    assert_eq!(registry.container.getConfigs().len(), 1);
    b.apply(m).forRoutes("items").unwrap();
    registry.registerMiddleware("first", b.build());
    assert_eq!(registry.container.getConfigs().len(), 2);
    registry.registerMiddleware("second", b.build());
    assert_eq!(registry.container.getConfigs().len(), 4);
}

#[test]
fn live_configuration_map_preserves_in_flight_requests() {
    let module = MiddlewareModule::new();
    let view = module.container.getConfigurations();
    module.container.reserveConfig("x");
    assert_eq!(view.len(), 1);
    let old = view.snapshot();
    let mut builder = MiddlewareBuilder::new();
    let m: Middleware = Arc::new(|_, _, next| next());
    builder.apply(m).forRoutes("users").unwrap();
    let entry = builder.build().pop().unwrap();
    view.insert("x", entry.clone());
    view.insert("x", entry);
    assert_eq!(old[0].1.len(), 0);
    assert_eq!(view.get("x").unwrap().len(), 1);
    assert_eq!(module.container.getMiddlewareCollection("x").len(), 1);
}

#[test]
fn deferred_next_keeps_mount_local_and_restores_original_url() {
    let mut builder = MiddlewareBuilder::new();
    let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let first = seen.clone();
    let m = MiddlewareModule::callback(move |req, _, next| {
        first.lock().unwrap().push(req.url());
        assert_eq!(req.originalUrl(), "/users/7/files?q=1");
        assert!(req.mountParams().contains_key("id"));
        std::thread::spawn(move || next(Ok(())));
    });
    let second = seen.clone();
    let root: Middleware = Arc::new(move |req, _, next| {
        second.lock().unwrap().push(req.url());
        assert!(!req.mountParams().contains_key("id"));
        next()
    });
    builder
        .apply(m)
        .forRoutes("users/:id")
        .unwrap()
        .apply(root)
        .forRoutes("/")
        .unwrap();
    let module = MiddlewareModule::new();
    module.registerMiddleware("root", builder.build());
    let end = seen.clone();
    block_on(module.registerRouteMiddleware(
        Arc::new(HttpRequest::new("GET", "/users/7/files?q=1")),
        crate::router::router_execution_context::RouterExecutionContext::emptyResponse(),
        Arc::new(move || {
            end.lock().unwrap().push("end".into());
            Box::pin(async { Ok(()) })
        }),
    ))
    .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        ["/files?q=1", "/users/7/files?q=1", "end"]
    );
}

#[test]
fn module_and_container_share_live_middleware_identity_across_refresh() {
    use crate::middleware::container::MiddlewareContainer;
    let app = block_on(NestFactory::create(
        &AppModule::definition(),
        NestFactoryOptions::embedded(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let ctx = app.getApplicationContext();
    let key = ctx.selectedModuleKey();
    let module = ctx.container().getModuleByKey(&key).unwrap();
    let registry = MiddlewareContainer::new(ctx.container());
    registry.reserveConfig(key.clone());
    registry.reserveConfig(key.clone());
    assert_eq!(registry.getConfigurations().len(), 1);
    let callback: Middleware = Arc::new(|_, _, next| next());
    let mut manual = MiddlewareBuilder::new();
    manual.apply(callback.clone()).forRoutes("/manual").unwrap();
    let mut generated = MiddlewareBuilder::new();
    generated.apply(callback).forRoutes("/generated").unwrap();
    registry.insertConfig(manual.build(), key.clone());
    let existing = module.middlewares();
    assert_eq!(existing.len(), 1);
    registry.replaceGeneratedConfigurations(vec![(key.clone(), generated.build().into())]);
    let active = registry.getMiddlewareCollection(&key);
    assert_eq!(active.len(), 2);
    for wrapper in active.values() {
        assert!(Arc::ptr_eq(
            &module.getMiddlewareById(wrapper.id()).unwrap(),
            wrapper
        ));
    }
    assert!(module.getMiddlewareById("missing").is_none());
    let old = active.values().last().unwrap();
    registry.replaceGeneratedConfigurations(vec![]);
    assert_eq!(module.middlewares().len(), 1);
    assert!(module.getMiddlewareById(old.id()).is_none());
    assert!(Arc::ptr_eq(&module.middlewares()[0].1, &existing[0].1));
    assert_eq!(active.len(), 2);
    drop(registry);
    assert!(module.middlewares().is_empty());
}
