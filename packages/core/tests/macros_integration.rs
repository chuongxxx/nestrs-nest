#![allow(non_snake_case)] // Preserve upstream method names in integration fixtures.
use nest_core::adapters::{
    AbstractHttpAdapter, HttpRequest, HttpResponse, HttpValue, MemoryHttpAdapter, ResponseRef,
};
use nest_core::application_config::{VersioningOptions, VersioningType};
use nest_core::guards::guards_consumer::Guard;
use nest_core::injector::instance_wrapper::{InjectionToken, Instance};
use nest_core::interfaces::module_definition_interface::{NativeModule, NativeProvider};
use nest_core::pipes::pipes_consumer::PipeTransform;
use nest_core::{Controller, Injectable, Module, NestFactory, NestFactoryOptions};
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
};
#[allow(dead_code)]
#[path = "../unit_tests/support/executor.rs"]
mod support;
use support::block_on;

struct Config(String);
struct Missing;
struct Service {
    config: Arc<Config>,
    missing: Option<Arc<Missing>>,
}
#[Injectable]
impl Service {
    #[Inject(fallible)]
    async fn new(
        #[Inject("CONFIG")] config: Arc<Config>,
        missing: Option<Arc<Missing>>,
    ) -> Result<Self, String> {
        Ok(Self { config, missing })
    }
}
fn config_provider() -> NativeProvider {
    NativeProvider::value(
        InjectionToken::named("CONFIG"),
        "config",
        Arc::new(Config("hello".into())),
    )
}
#[Module(providers = [Service], custom_providers = [config_provider()], exports = [Service])]
#[derive(Default)]
struct Shared;

struct GreetingController {
    service: Arc<Service>,
}
#[Controller(path = ["greet", "hello"], version = "1")]
impl GreetingController {
    #[Inject]
    fn new(service: Arc<Service>) -> Self {
        Self { service }
    }
    #[Get(":name")]
    #[Header("X-Test", "macro")]
    async fn greet(
        &self,
        #[Param("name")] name: String,
        #[Query("lang")] lang: Arc<HttpValue>,
    ) -> String {
        assert!(self.service.missing.is_none());
        format!("{} {name} {lang:?}", self.service.config.0)
    }
    #[Post("echo")]
    #[HttpCode(202)]
    #[Version("2")]
    fn echo(&self, #[Body] body: HttpValue) -> HttpValue {
        body
    }
    #[Get("private")]
    #[UseGuards(deny())]
    fn private(&self) -> String {
        panic!("guard was bypassed")
    }
    #[Post("upper")]
    #[UsePipes(upper())]
    fn upper(&self, #[Body] body: String) -> String {
        body
    }
    #[Get("head")]
    fn req(&self, #[Req] request: Arc<HttpRequest>, #[Headers("X-Test")] header: String) -> String {
        format!("{}:{header}", request.method)
    }
    #[Get("manual-false")]
    fn manual_false(&self, #[Response(passthrough = false)] response: ResponseRef) -> String {
        nest_core::adapters::MemoryHttpAdapter
            .reply(
                &response,
                Some(Arc::new(HttpValue::from("manual-only"))),
                Some(203),
            )
            .unwrap();
        "ignored".into()
    }
    #[Get("manual")]
    fn manual(&self, #[Res(passthrough = true)] response: ResponseRef) -> String {
        response
            .lock()
            .unwrap()
            .headers
            .insert("x-manual".to_owned(), vec!["yes".to_owned()]);
        "ok".into()
    }
}
fn deny() -> Guard {
    Arc::new(|_| Box::pin(async { Ok(false) }))
}
fn upper() -> PipeTransform {
    Arc::new(|v, _| {
        Box::pin(async move {
            let v = v.downcast::<HttpValue>().map_err(|_| "not HttpValue")?;
            let HttpValue::String(s) = v.as_ref() else {
                return Err("not string".into());
            };
            Ok(Arc::new(HttpValue::String(s.to_uppercase())) as Instance)
        })
    })
}
#[Module(imports=[Shared], controllers=[GreetingController])]
#[derive(Default)]
struct Root;
fn app<M: NativeModule>() -> nest_core::NestApplication {
    block_on(NestFactory::create(
        &M::definition(),
        NestFactoryOptions {
            workers: 4,
            ..Default::default()
        },
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap()
}
fn value(r: &HttpResponse) -> HttpValue {
    r.body
        .as_ref()
        .unwrap()
        .downcast_ref::<HttpValue>()
        .unwrap()
        .clone()
}
#[test]
fn generated_module_injects_imported_service_and_auto_discovers_routes() {
    let app = app::<Root>();
    app.setGlobalPrefix("api");
    app.getConfig().enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec![],
    });
    let mut req = HttpRequest::new("GET", "/api/v1/greet/Ada");
    req.query.insert("lang".into(), HttpValue::from("vi"));
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(res.status, Some(200));
    assert_eq!(value(&res), HttpValue::from("hello Ada String(\"vi\")"));
    assert_eq!(res.headers.get("x-test").unwrap(), &["macro"]);
    let mut req = HttpRequest::new("POST", "/api/v2/hello/echo");
    req.body = HttpValue::from("message");
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(res.status, Some(202));
    assert_eq!(value(&res), HttpValue::from("message"));
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("POST", "/api/v1/hello/echo")))
            .unwrap()
            .status,
        Some(404)
    );
    block_on(app.close()).unwrap();
}
#[test]
fn generated_enhancers_and_parameter_binding_use_native_pipeline() {
    let app = app::<Root>();
    // No versioning configured: versions are metadata only.
    app.getConfig().setRouteResolutionStrategy(Some(
        nest_core::application_config::RouteResolutionStrategy::Specificity,
    ));
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/greet/private")))
            .unwrap()
            .status,
        Some(403)
    );
    let mut req = HttpRequest::new("POST", "/hello/upper");
    req.body = HttpValue::from("lower");
    assert_eq!(
        value(&block_on(app.dispatch(req)).unwrap()),
        HttpValue::from("LOWER")
    );
    let mut req = HttpRequest::new("GET", "/hello/head");
    req.setHeader("X-Test", "value");
    assert_eq!(
        value(&block_on(app.dispatch(req)).unwrap()),
        HttpValue::from("GET:value")
    );
    let res = block_on(app.dispatch(HttpRequest::new("GET", "/hello/manual"))).unwrap();
    assert_eq!(res.headers.get("x-manual").unwrap(), &["yes"]);
    let manual = block_on(app.dispatch(HttpRequest::new("GET", "/hello/manual-false"))).unwrap();
    assert_eq!(manual.status, Some(203));
    assert_eq!(
        manual.body.unwrap().downcast_ref::<HttpValue>(),
        Some(&HttpValue::from("manual-only"))
    );
    assert_eq!(value(&res), HttpValue::from("ok"));
}
static COUNT: AtomicUsize = AtomicUsize::new(0);
static GATE: std::sync::OnceLock<Barrier> = std::sync::OnceLock::new();
struct RequestController {
    request: Arc<HttpRequest>,
    id: usize,
}
#[Controller(path="scoped",scope=REQUEST)]
impl RequestController {
    #[Inject]
    fn new(#[Inject("REQUEST")] request: Arc<HttpRequest>) -> Self {
        Self {
            request,
            id: COUNT.fetch_add(1, Ordering::SeqCst),
        }
    }
    #[Get(":id")]
    fn hello(&self, #[Req] request: Arc<HttpRequest>, #[Param("id")] id: String) -> String {
        assert!(Arc::ptr_eq(&self.request, &request));
        GATE.get().unwrap().wait();
        format!("{id}:{}", self.id)
    }
}
#[Module(controllers=[RequestController])]
#[derive(Default)]
struct RequestRoot;
#[test]
fn eight_simultaneous_macro_requests_resolve_separate_controller_instances() {
    let app = app::<RequestRoot>();
    GATE.set(Barrier::new(8)).unwrap();
    std::thread::scope(|s| {
        let handles = (0..8)
            .map(|i| {
                let app = &app;
                s.spawn(move || {
                    let res =
                        block_on(app.dispatch(HttpRequest::new("GET", format!("/scoped/{i}"))))
                            .unwrap();
                    assert_eq!(res.status, Some(200));
                    let HttpValue::String(v) = value(&res) else {
                        panic!()
                    };
                    assert!(v.starts_with(&format!("{i}:")));
                    v.split(':').nth(1).unwrap().parse::<usize>().unwrap()
                })
            })
            .collect::<Vec<_>>();
        let ids = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(ids.len(), 8);
    });
    assert_eq!(COUNT.load(Ordering::SeqCst), 8);
}

use nest_core::interceptors::interceptors_consumer::NestInterceptor;
use nest_core::interfaces::module_definition_interface::NativeInjectable;
use nest_core::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata;
use nest_core::router::router_response_controller::RedirectResponse;
use nest_core::router::sse_stream::{EventFuture, EventSource, MessageEvent, SseBody};
use nest_core::router::streaming_body::StreamingBody;
use nest_core::services::{
    Reflector,
    reflector_service::{MetadataTarget, MetadataValue},
};
use std::sync::{Mutex, OnceLock};
#[Injectable]
#[derive(Default)]
struct DefaultProvider;
#[derive(Default)]
struct LifecycleService {
    config: OnceLock<Arc<Config>>,
    log: Mutex<Vec<String>>,
}
#[Injectable(metadata=[("role", MetadataValue::String("service".into()))])]
impl LifecycleService {
    #[InjectProperty(fallible)]
    fn bind_config(&self, #[Inject("CONFIG")] config: Arc<Config>) -> Result<(), String> {
        self.config
            .set(config)
            .map_err(|_| "config already set".into())
    }
    #[OnModuleInit]
    async fn init(&self) {
        assert_eq!(self.config.get().unwrap().0, "hello");
        self.log.lock().unwrap().push("init".into());
    }
    #[OnApplicationBootstrap(fallible)]
    fn bootstrap(&self) -> Result<(), String> {
        self.log.lock().unwrap().push("bootstrap".into());
        Ok(())
    }
    #[OnModuleDestroy]
    fn destroy(&self) {
        self.log.lock().unwrap().push("destroy".into());
    }
    #[BeforeApplicationShutdown]
    fn before(&self, signal: Option<String>) {
        self.log.lock().unwrap().push(format!("before:{signal:?}"));
    }
    #[OnApplicationShutdown]
    async fn shutdown(&self, signal: Option<String>) {
        self.log
            .lock()
            .unwrap()
            .push(format!("shutdown:{signal:?}"));
    }
}
#[Module(providers=[LifecycleService,DefaultProvider],custom_providers=[config_provider()])]
#[derive(Default)]
struct LifecycleRoot;
#[test]
fn property_injection_precedes_lifecycle_and_all_five_hooks_run() {
    let app = block_on(NestFactory::createApplicationContext(
        &LifecycleRoot::definition(),
        Default::default(),
    ))
    .unwrap();
    let svc = app
        .get(&InjectionToken::of::<LifecycleService>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<LifecycleService>()
        .unwrap();
    assert!(
        app.get(&InjectionToken::of::<DefaultProvider>(), None)
            .is_ok()
    );
    assert_eq!(svc.log.lock().unwrap().as_slice(), ["init", "bootstrap"]);
    block_on(app.close(Some("SIGTERM".into()))).unwrap();
    assert_eq!(
        svc.log.lock().unwrap().as_slice(),
        [
            "init",
            "bootstrap",
            "destroy",
            "before:Some(\"SIGTERM\")",
            "shutdown:Some(\"SIGTERM\")"
        ]
    );
}
fn decorated_interceptor() -> NestInterceptor {
    Arc::new(|_, next| {
        Box::pin(async move {
            let v = next().await?;
            let HttpValue::String(s) = v.downcast_ref::<HttpValue>().unwrap() else {
                return Err("expected string".into());
            };
            Ok(Arc::new(HttpValue::String(format!("wrapped:{s}"))) as Instance)
        })
    })
}
fn custom_filter() -> ExceptionFilterMetadata {
    ExceptionFilterMetadata {
        statuses: vec![500],
        func: Arc::new(|_, _, response| {
            Box::pin(async move {
                use nest_core::adapters::AbstractHttpAdapter;
                MemoryHttpAdapter.reply(
                    &response,
                    Some(Arc::new(HttpValue::from("filtered"))),
                    Some(418),
                )?;
                Ok(true)
            })
        }),
    }
}
struct Events(std::vec::IntoIter<MessageEvent>);
impl EventSource for Events {
    fn next(&mut self) -> EventFuture<'_> {
        Box::pin(async { Ok(self.0.next()) })
    }
    fn cancel(&mut self) {
        self.0 = Vec::new().into_iter()
    }
}
#[derive(Default)]
struct MoreController;
#[Controller(path="more", host="example.test", metadata=[("access",MetadataValue::String("class".into()))])]
impl MoreController {
    #[Get("meta")]
    #[SetMetadata("access",MetadataValue::String("method".into()))]
    #[UseInterceptors(decorated_interceptor())]
    fn metadata(&self, #[Query("maybe")] maybe: Option<String>) -> String {
        maybe.unwrap_or_else(|| "empty".into())
    }
    #[Post("filter")]
    #[UseFilters(custom_filter())]
    fn failure(&self) -> Result<String, String> {
        Err("private detail".into())
    }
    #[Get("redirect")]
    #[Redirect("/target", 307)]
    fn default_redirect(&self) {}
    #[Get("redirect2")]
    #[Redirect("/target")]
    fn dynamic_redirect(&self) -> RedirectResponse {
        RedirectResponse {
            url: "/other".into(),
            statusCode: Some(301),
        }
    }
    #[Sse("events")]
    fn events(&self) -> StreamingBody {
        StreamingBody::new(SseBody::new(Events(
            vec![MessageEvent {
                data: Some(HttpValue::from("hello")),
                ..Default::default()
            }]
            .into_iter(),
        )))
    }
    #[Post("pipe")]
    fn local_pipe(
        &self,
        #[Body]
        #[UsePipes(upper())]
        body: String,
    ) -> String {
        body
    }
    #[Get("custom")]
    fn custom(
        &self,
        #[Custom(extract_header(), "x-custom")]
        #[UsePipes(upper())]
        val: String,
    ) -> String {
        val
    }
    #[Post("raw")]
    fn raw(&self, #[RawBody] body: Vec<u8>) -> Vec<u8> {
        body
    }
}
#[Module(controllers=[MoreController], path="module", metadata=[("module",MetadataValue::Bool(true))])]
#[derive(Default)]
struct MoreRoot;
fn host_req(method: &str, path: &str) -> HttpRequest {
    let mut r = HttpRequest::new(method, path);
    r.setHeader("host", "example.test");
    r
}
#[test]
fn declared_metadata_visible_to_injected_reflector_and_not_leaked_to_other_apps() {
    let app = app::<MoreRoot>();
    let reflector = app
        .getApplicationContext()
        .get(&InjectionToken::of::<Reflector>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Reflector>()
        .unwrap();
    let class = MetadataTarget::class::<MoreController>();
    let method = MetadataTarget {
        method: Some("metadata".into()),
        ..class.clone()
    };
    assert_eq!(
        reflector.get("access", &class),
        Some(MetadataValue::String("class".into()))
    );
    assert_eq!(
        reflector.getAllAndOverride("access", &[method.clone(), class.clone()]),
        Some(MetadataValue::String("method".into()))
    );
    assert_eq!(
        reflector.get("module", &MetadataTarget::class::<MoreRoot>()),
        Some(MetadataValue::Bool(true))
    );
    let other = app_for_other();
    let other_reflector = other
        .getApplicationContext()
        .get(&InjectionToken::of::<Reflector>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Reflector>()
        .unwrap();
    assert_eq!(other_reflector.get("access", &class), None);
    drop(app);
    assert_eq!(reflector.get("access", &class), None);
}
fn app_for_other() -> nest_core::NestApplication {
    app::<Root>()
}
#[test]
fn module_path_host_filter_interceptor_optional_query_and_parameter_pipe() {
    let app = app::<MoreRoot>();
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/module/more/meta")))
            .unwrap()
            .status,
        Some(404)
    );
    assert_eq!(
        value(&block_on(app.dispatch(host_req("GET", "/module/more/meta"))).unwrap()),
        HttpValue::from("wrapped:empty")
    );
    let mut req = host_req("GET", "/module/more/meta");
    req.query.insert("maybe".into(), HttpValue::from("present"));
    assert_eq!(
        value(&block_on(app.dispatch(req)).unwrap()),
        HttpValue::from("wrapped:present")
    );
    let mut req = host_req("POST", "/module/more/pipe");
    req.body = HttpValue::from("lower");
    assert_eq!(
        value(&block_on(app.dispatch(req)).unwrap()),
        HttpValue::from("LOWER")
    );
    let mut req = host_req("POST", "/module/more/raw");
    req.rawBody = vec![1, 2, 3];
    assert_eq!(
        value(&block_on(app.dispatch(req)).unwrap()),
        HttpValue::Bytes(vec![1, 2, 3])
    );
}
#[test]
fn decorator_filter_redirect_and_sse_execute_in_existing_pipeline() {
    let app = app::<MoreRoot>();
    let res = block_on(app.dispatch(host_req("POST", "/module/more/filter"))).unwrap();
    assert_eq!(res.status, Some(418));
    assert_eq!(value(&res), HttpValue::from("filtered"));
    let res = block_on(app.dispatch(host_req("GET", "/module/more/redirect"))).unwrap();
    assert_eq!(res.status, Some(307));
    assert_eq!(res.headers.get("location").unwrap(), &["/target"]);
    let res = block_on(app.dispatch(host_req("GET", "/module/more/redirect2"))).unwrap();
    assert_eq!(res.status, Some(301));
    assert_eq!(res.headers.get("location").unwrap(), &["/other"]);
    let res = block_on(app.dispatch(host_req("GET", "/module/more/events"))).unwrap();
    assert_eq!(
        res.headers.get("content-type").unwrap(),
        &["text/event-stream"]
    );
    let body = value(&res);
    let HttpValue::Bytes(bytes) = body else {
        panic!("expected SSE bytes: {body:?}")
    };
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        "\nid: 1\ndata: hello\n\n"
    );
}
#[Module(imports=[CycleB])]
#[derive(Default)]
struct CycleA;
#[Module(imports=[CycleA])]
#[derive(Default)]
struct CycleB;
#[test]
fn macro_static_module_cycles_scan_without_recursive_expansion() {
    let app = block_on(NestFactory::createApplicationContext(
        &CycleA::definition(),
        Default::default(),
    ))
    .unwrap();
    assert!(app.get(&InjectionToken::of::<CycleA>(), None).is_ok());
    assert!(app.get(&InjectionToken::of::<CycleB>(), None).is_ok());
    assert_eq!(app.container().getModules().len(), 3);
}
#[test]
fn explicit_and_macro_metadata_contracts_are_shared() {
    let descriptor = MoreController::provider();
    assert!(descriptor.controller.is_some());
    let methods_key = nest_core::repl::native_functions::NATIVE_METHODS_METADATA;
    assert_eq!(
        descriptor
            .metadata
            .iter()
            .filter(|entry| entry.key != methods_key)
            .count(),
        2
    );
    let methods = descriptor
        .metadata
        .iter()
        .find(|entry| entry.key == methods_key)
        .expect("compile-time method metadata");
    assert!(matches!(&methods.value, MetadataValue::Array(_)));

    assert_eq!(
        descriptor.registration.token,
        InjectionToken::of::<MoreController>()
    );
    assert!(
        LifecycleService::provider()
            .constructor
            .unwrap()
            .properties
            .len()
            == 1
    );
}

fn extract_header() -> nest_core::helpers::context_utils::CustomParamFactory {
    Arc::new(|data, context| {
        Box::pin(async move {
            assert_eq!(context.getType(), "http");
            assert_eq!(context.getHandler(), Some("custom"));
            let req = context
                .switchToHttp()
                .getRequest()
                .unwrap()
                .clone()
                .downcast::<HttpRequest>()
                .map_err(|_| "wrong request type")?;
            let key = data.ok_or("missing key")?;
            Ok(Arc::new(HttpValue::from(req.header(&key).ok_or("missing header")?)) as Instance)
        })
    })
}
#[test]
fn custom_parameter_factory_shares_execution_context_and_pipe_chain() {
    let app = app::<MoreRoot>();
    let mut req = host_req("GET", "/module/more/custom");
    req.setHeader("x-custom", "native");
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(res.status, Some(200));
    assert_eq!(value(&res), HttpValue::from("NATIVE"));
}
#[test]
fn automatic_and_manual_routes_coexist_and_update_atomically() {
    use nest_core::router::{
        interfaces::resolved_route_interface::ResolvedRoute,
        router_execution_context::HandlerMetadata,
    };
    fn manual(path: &str) -> ResolvedRoute {
        ResolvedRoute::new(
            "GET",
            path,
            HandlerMetadata::new(
                "manual",
                Arc::new(|_, _, _, _| {
                    Box::pin(async { Ok(Arc::new(HttpValue::from("manual")) as Instance) })
                }),
            ),
        )
        .unwrap()
    }
    let app = app::<MoreRoot>();
    app.registerRouter(vec![manual("/explicit")]).unwrap();
    assert_eq!(
        value(&block_on(app.dispatch(HttpRequest::new("GET", "/explicit"))).unwrap()),
        HttpValue::from("manual")
    );
    assert_eq!(
        value(&block_on(app.dispatch(host_req("GET", "/module/more/meta"))).unwrap()),
        HttpValue::from("wrapped:empty")
    );
    app.registerRouter(vec![manual("/second")]).unwrap();
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/explicit")))
            .unwrap()
            .status,
        Some(404)
    );
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/second")))
            .unwrap()
            .status,
        Some(200)
    );
    assert_eq!(
        block_on(app.dispatch(host_req("GET", "/module/more/meta")))
            .unwrap()
            .status,
        Some(200)
    );
}
static TRANSIENT_COUNT: AtomicUsize = AtomicUsize::new(0);
struct TransientService(usize);
#[Injectable(scope=TRANSIENT)]
impl TransientService {
    #[Inject]
    fn new() -> Self {
        Self(TRANSIENT_COUNT.fetch_add(1, Ordering::SeqCst))
    }
}
struct ConsumerA(Arc<TransientService>);
#[Injectable]
impl ConsumerA {
    #[Inject]
    fn new(v: Arc<TransientService>) -> Self {
        Self(v)
    }
}
struct ConsumerB(Arc<TransientService>);
#[Injectable]
impl ConsumerB {
    #[Inject]
    fn new(v: Arc<TransientService>) -> Self {
        Self(v)
    }
}
#[Module(providers=[TransientService,ConsumerA,ConsumerB])]
#[derive(Default)]
struct TransientRoot;
#[test]
fn macro_transient_scope_is_distinct_per_consumer() {
    let app = block_on(NestFactory::createApplicationContext(
        &TransientRoot::definition(),
        Default::default(),
    ))
    .unwrap();
    let a = app
        .get(&InjectionToken::of::<ConsumerA>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<ConsumerA>()
        .unwrap();
    let b = app
        .get(&InjectionToken::of::<ConsumerB>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<ConsumerB>()
        .unwrap();
    assert_ne!(a.0.0, b.0.0);
    assert!(!Arc::ptr_eq(&a.0, &b.0));
}

// Canonical special upstream names, legacy spellings, and normal Rust attributes
// all traverse the same metadata/dispatch path.
#[derive(Default)]
struct NamingController;
#[Controller("naming")]
impl NamingController {
    #[QueryMethod("lookup")]
    fn lookup(&self, #[Query("q")] q: String, #[Request] req: Arc<HttpRequest>) -> String {
        format!("{}:{q}", req.method)
    }

    #[Move("move")]
    #[http_code(202)]
    fn move_item(&self, #[Response(passthrough)] res: ResponseRef) -> String {
        res.lock()
            .unwrap()
            .headers
            .insert("x-name".into(), vec!["alias".into()]);
        "moved".into()
    }

    #[post("file")]
    fn file(
        &self,
        #[UploadedFile] file: HttpValue,
        #[UploadedFiles] files: HttpValue,
    ) -> HttpValue {
        HttpValue::Array(vec![file, files])
    }
}
#[nest_core::module(controllers=[NamingController])]
#[derive(Default)]
struct NamingRoot;

#[test]
fn pascalcase_special_names_and_legacy_aliases_share_dispatch() {
    let app = app::<NamingRoot>();
    let mut req = HttpRequest::new("QUERY", "/naming/lookup");
    req.query.insert("q".into(), HttpValue::from("needle"));
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(res.status, Some(200));
    assert_eq!(value(&res), HttpValue::from("QUERY:needle"));
    let res = block_on(app.dispatch(HttpRequest::new("MOVE", "/naming/move"))).unwrap();
    assert_eq!(res.status, Some(202));
    assert_eq!(value(&res), HttpValue::from("moved"));
    assert_eq!(res.headers.get("x-name").unwrap(), &["alias"]);
    let mut req = HttpRequest::new("POST", "/naming/file");
    req.file = Some(HttpValue::from("one"));
    req.files = Some(HttpValue::from("many"));
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(
        value(&res),
        HttpValue::Array(vec![HttpValue::from("one"), HttpValue::from("many")])
    );
    block_on(app.close()).unwrap();
}

#[test]
fn pascalcase_macro_graph_and_security_hooks_use_real_pipeline() {
    let mut options = NestFactoryOptions::default();
    options.context.snapshot = true;
    #[Module(imports=[Shared], controllers=[GreetingController])]
    #[derive(Default)]
    struct SecurityApp;
    let app = block_on(NestFactory::create(
        &SecurityApp::definition(),
        options,
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    app.enableCsrfProtection(Default::default()).unwrap();
    app.useSecurityHeaders(&Default::default()).unwrap();
    let mut req = HttpRequest::new("POST", "/greet/echo");
    req.setHeader("Sec-Fetch-Site", "cross-site");
    let res = block_on(app.dispatch(req)).unwrap();
    assert_eq!(res.status, Some(403));
    assert_eq!(res.headers["x-content-type-options"], vec!["nosniff"]);
    let graph = app
        .getApplicationContext()
        .container()
        .serializedGraph()
        .toJSON();
    assert!(
        graph
            .entrypoints
            .values()
            .flatten()
            .any(|e| e.methodName == "echo")
    );
    assert!(
        graph
            .entrypoints
            .values()
            .flatten()
            .all(|e| graph.nodes.contains_key(&e.classNodeId))
    );
    let res = block_on(app.dispatch(HttpRequest::new("GET", "/not-found"))).unwrap();
    assert_eq!(res.status, Some(404));
    assert!(res.headers.contains_key("content-security-policy"));
}

#[test]
fn global_and_optional_decorators_preserve_module_and_injection_semantics() {
    use nest_core::Global;
    #[derive(Default)]
    #[Injectable]
    struct SharedValue;
    #[Global]
    #[Module(providers=[SharedValue],exports=[SharedValue])]
    #[derive(Default)]
    struct GlobalModule;
    #[Module]
    #[Global]
    #[derive(Default)]
    struct SecondGlobal;
    struct Consumer {
        value: Arc<SharedValue>,
        missing: Option<Arc<Missing>>,
    }
    #[Injectable]
    impl Consumer {
        #[Inject]
        fn new(value: Arc<SharedValue>, #[Optional] missing: Option<Arc<Missing>>) -> Self {
            Self { value, missing }
        }
    }
    #[Module(providers=[Consumer],exports=[Consumer])]
    #[derive(Default)]
    struct ConsumerModule;
    #[Module(imports=[GlobalModule,SecondGlobal,ConsumerModule])]
    #[derive(Default)]
    struct Root;
    let app = block_on(NestFactory::createApplicationContext(
        &Root::definition(),
        Default::default(),
    ))
    .unwrap();
    let c = app
        .get(&InjectionToken::of::<Consumer>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Consumer>()
        .unwrap();
    let v = app
        .get(&InjectionToken::of::<SharedValue>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<SharedValue>()
        .unwrap();
    assert!(Arc::ptr_eq(&c.value, &v));
    assert!(c.missing.is_none());
    assert!(
        app.container()
            .getModules()
            .values()
            .iter()
            .any(|m| m.metatype() == &InjectionToken::of::<SecondGlobal>() && m.isGlobal())
    );
}

// CP06: real class-based DI enhancers, registered by scanner rather than by users.
#[allow(non_snake_case)]
mod di_enhancer_tests {
    use super::*;
    use nest_core::exceptions::base_exception_filter::HttpError;
    use nest_core::guards::guards_consumer::GuardFuture;
    use nest_core::helpers::{
        context_utils::{CanActivate, ExceptionFilterClass, InterceptorClass, PipeTransformClass},
        execution_context_host::ExecutionContextHost,
    };
    use nest_core::interceptors::interceptors_consumer::{CallHandler, InterceptorFuture};
    use nest_core::pipes::pipes_consumer::{PipeArgumentMetadata, PipeFuture};
    use nest_core::router::interfaces::exceptions_filter_interface::FilterFuture;
    static CREATED: AtomicUsize = AtomicUsize::new(0);
    struct RequestGuard {
        request: Arc<HttpRequest>,
    }
    #[Injectable(scope=REQUEST)]
    impl RequestGuard {
        #[Inject]
        fn new(#[Inject("REQUEST")] request: Arc<HttpRequest>) -> Self {
            CREATED.fetch_add(1, Ordering::SeqCst);
            Self { request }
        }
    }
    impl CanActivate for RequestGuard {
        fn canActivate(self: Arc<Self>, ctx: ExecutionContextHost) -> GuardFuture {
            Box::pin(async move {
                let req = ctx
                    .switchToHttp()
                    .getRequest()
                    .unwrap()
                    .clone()
                    .downcast::<HttpRequest>()
                    .unwrap();
                assert!(Arc::ptr_eq(&req, &self.request));
                Ok(req.header("x-allow") == Some("yes"))
            })
        }
    }
    #[derive(Default)]
    #[Injectable]
    struct Suffix;
    struct ClassPipe {
        suffix: Arc<Suffix>,
    }
    #[Injectable]
    impl ClassPipe {
        #[Inject]
        fn new(suffix: Arc<Suffix>) -> Self {
            Self { suffix }
        }
    }
    impl PipeTransformClass for ClassPipe {
        fn transform(self: Arc<Self>, value: Instance, _: PipeArgumentMetadata) -> PipeFuture {
            Box::pin(async move {
                let _ = &self.suffix;
                let text = value
                    .downcast_ref::<HttpValue>()
                    .and_then(|v| {
                        if let HttpValue::String(s) = v {
                            Some(s.as_str())
                        } else {
                            None
                        }
                    })
                    .or_else(|| value.downcast_ref::<String>().map(String::as_str))
                    .ok_or("text required")?;
                Ok(Arc::new(format!("{text}!")) as Instance)
            })
        }
    }
    #[derive(Default)]
    #[Injectable]
    struct ClassInterceptor;
    impl InterceptorClass for ClassInterceptor {
        fn intercept(
            self: Arc<Self>,
            _: ExecutionContextHost,
            next: CallHandler,
        ) -> InterceptorFuture {
            Box::pin(async move {
                let _ = self;
                let v = next().await?;
                let HttpValue::String(text) = v.downcast_ref::<HttpValue>().unwrap() else {
                    panic!("string expected")
                };
                Ok(Arc::new(HttpValue::String(format!("[{text}]"))) as Instance)
            })
        }
    }
    struct ClassFilter {
        request: Arc<HttpRequest>,
    }
    #[Injectable(scope=REQUEST)]
    impl ClassFilter {
        #[Inject]
        fn new(#[Inject("REQUEST")] request: Arc<HttpRequest>) -> Self {
            Self { request }
        }
    }
    impl ExceptionFilterClass for ClassFilter {
        fn statuses() -> Vec<u16> {
            vec![403]
        }
        fn catch(
            self: Arc<Self>,
            _: HttpError,
            req: Arc<HttpRequest>,
            res: ResponseRef,
        ) -> FilterFuture {
            Box::pin(async move {
                assert!(Arc::ptr_eq(&req, &self.request));
                let mut res = res.lock().unwrap();
                res.status = Some(418);
                res.body = Some(Arc::new(HttpValue::String("denied by DI filter".into())));
                res.sent = true;
                Ok(true)
            })
        }
    }
    fn prefix() -> PipeTransform {
        Arc::new(|v, _| {
            Box::pin(async move {
                let s = v.downcast_ref::<String>().unwrap();
                Ok(Arc::new(format!("before:{s}")) as Instance)
            })
        })
    }
    #[derive(Default)]
    struct Protected;
    #[Controller(path="di", guards=[Di(RequestGuard)])]
    impl Protected {
        #[Get("a/:name")]
        #[UseGuards(Di(RequestGuard))]
        #[UsePipes(Di(ClassPipe), prefix())]
        #[UseInterceptors(Di(ClassInterceptor))]
        #[UseFilters(Di(ClassFilter))]
        fn a(
            &self,
            #[Param("name")]
            #[UsePipes(Di(ClassPipe))]
            name: String,
        ) -> String {
            name
        }
    }
    #[Module(controllers=[Protected], providers=[Suffix])]
    #[derive(Default)]
    struct DiRoot;
    #[test]
    fn class_enhancers_auto_registered_request_scoped_order_and_concurrency() {
        let app = app::<DiRoot>();
        let denied = block_on(app.dispatch(HttpRequest::new("GET", "/di/a/no"))).unwrap();
        assert_eq!(denied.status, Some(418));
        assert_eq!(
            value(&denied),
            HttpValue::String("denied by DI filter".into())
        );
        std::thread::scope(|scope| {
            let jobs = (0..8)
                .map(|i| {
                    let app = &app;
                    scope.spawn(move || {
                        let mut req = HttpRequest::new("GET", format!("/di/a/{i}"));
                        req.setHeader("x-allow", "yes");
                        let res = block_on(app.dispatch(req)).unwrap();
                        assert_eq!(res.status, Some(200));
                        assert_eq!(value(&res), HttpValue::String(format!("[before:{i}!!]")));
                    })
                })
                .collect::<Vec<_>>();
            for job in jobs {
                job.join().unwrap();
            }
        });
        assert_eq!(CREATED.load(Ordering::SeqCst), 9);
        let container = app.getApplicationContext().container();
        let module = container
            .getModules()
            .values()
            .into_iter()
            .find(|m| m.metatype() == &InjectionToken::of::<DiRoot>())
            .unwrap();
        assert_eq!(module.injectables().len(), 4);
    }
}

#[allow(non_snake_case)]
mod global_enhancer_tests {
    use super::*;
    use nest_core::constants::{APP_GUARD, APP_PIPE};
    use nest_core::injector::instance_wrapper::{
        DependencySpec, NativeConstructor, Provider, Scope,
    };
    use nest_core::injector::module::ProviderRegistration;
    static GLOBAL_CALLS: AtomicUsize = AtomicUsize::new(0);
    fn global_guard_value() -> NativeProvider {
        let guard: Guard = Arc::new(|_| {
            Box::pin(async {
                GLOBAL_CALLS.fetch_add(1, Ordering::SeqCst);
                Ok(true)
            })
        });
        NativeProvider::value(
            InjectionToken::named(APP_GUARD),
            "global-value",
            Arc::new(guard),
        )
    }
    fn global_guard_factory(scope: Scope) -> NativeProvider {
        let dep = InjectionToken::named("REQUEST");
        let mut registration = ProviderRegistration::custom(
            InjectionToken::named(APP_GUARD),
            "global-factory",
            Provider::Factory {
                inject: vec![dep.clone()],
            },
        );
        registration.scope = scope;
        NativeProvider::new(registration).with_constructor(NativeConstructor::sync(
            vec![DependencySpec::required(dep)],
            |args| {
                let req = args[0].clone().unwrap().downcast::<HttpRequest>().unwrap();
                let guard: Guard = Arc::new(move |ctx| {
                    let req = req.clone();
                    Box::pin(async move {
                        let actual = ctx
                            .switchToHttp()
                            .getRequest()
                            .unwrap()
                            .clone()
                            .downcast::<HttpRequest>()
                            .unwrap();
                        assert!(Arc::ptr_eq(&actual, &req));
                        Ok(req.header("x-global") == Some("yes"))
                    })
                });
                Ok(Arc::new(guard) as Instance)
            },
        ))
    }
    fn global_pipe_alias() -> NativeProvider {
        NativeProvider::new(ProviderRegistration::custom(
            InjectionToken::named(APP_PIPE),
            "global-pipe-alias",
            Provider::Existing(InjectionToken::named("global-pipe")),
        ))
    }
    fn global_pipe() -> NativeProvider {
        let pipe: PipeTransform = Arc::new(|v, _| {
            Box::pin(async move {
                let HttpValue::String(s) = v.downcast_ref::<HttpValue>().unwrap() else {
                    panic!("string expected")
                };
                Ok(Arc::new(format!("global:{s}")) as Instance)
            })
        });
        NativeProvider::value(
            InjectionToken::named("global-pipe"),
            "global-pipe",
            Arc::new(pipe),
        )
    }
    #[derive(Default)]
    struct GlobalController;
    #[Controller("glob")]
    impl GlobalController {
        #[Get(":value")]
        fn handler(&self, #[Param("value")] value: String) -> String {
            value
        }
    }
    #[Module(controllers=[GlobalController],custom_providers=[global_guard_value(),global_guard_factory(Scope::REQUEST),global_pipe(),global_pipe_alias()])]
    #[derive(Default)]
    struct GlobalRoot;
    #[test]
    fn duplicate_app_tokens_and_scoped_factory_and_alias_apply_to_real_requests() {
        let app = app::<GlobalRoot>();
        let cfg = app.getConfig();
        assert_eq!(cfg.getGlobalGuards().len(), 1);
        assert_eq!(cfg.getGlobalRequestGuards().len(), 1);
        assert_eq!(cfg.getGlobalPipes().len(), 1);
        assert_eq!(
            block_on(app.dispatch(HttpRequest::new("GET", "/glob/abc")))
                .unwrap()
                .status,
            Some(403)
        );
        std::thread::scope(|scope| {
            let jobs = (0..8)
                .map(|i| {
                    let app = &app;
                    scope.spawn(move || {
                        let mut req = HttpRequest::new("GET", format!("/glob/{i}"));
                        req.setHeader("x-global", "yes");
                        let r = block_on(app.dispatch(req)).unwrap();
                        assert_eq!(r.status, Some(200));
                        assert_eq!(value(&r), HttpValue::String(format!("global:{i}")));
                    })
                })
                .collect::<Vec<_>>();
            for job in jobs {
                job.join().unwrap();
            }
        });
        assert_eq!(GLOBAL_CALLS.load(Ordering::SeqCst), 9);
    }
    fn invalid_guard() -> NativeProvider {
        NativeProvider::value(
            InjectionToken::named(APP_GUARD),
            "bad-guard",
            Arc::new(17usize),
        )
    }
    #[Module(custom_providers=[invalid_guard()])]
    #[derive(Default)]
    struct InvalidRoot;
    #[Module(custom_providers=[global_guard_factory(Scope::DEFAULT)])]
    #[derive(Default)]
    struct InvalidScopeRoot;
    #[test]
    fn invalid_global_guards_fail_bootstrap_instead_of_running_without_auth() {
        let result = block_on(NestFactory::create(
            &InvalidRoot::definition(),
            NestFactoryOptions::embedded(),
            Arc::new(MemoryHttpAdapter),
        ));
        assert!(result.err().unwrap().contains("canActivate"));
        let result = block_on(NestFactory::create(
            &InvalidScopeRoot::definition(),
            NestFactoryOptions::embedded(),
            Arc::new(MemoryHttpAdapter),
        ));
        assert!(result.err().unwrap().contains("request-scoped provider"));
    }
}
#[derive(Default)]
struct SignedCookieController;
#[Controller("cookie")]
impl SignedCookieController {
    #[Get("id")]
    fn getId(&self, #[SignedCookies("id")] id: Option<String>) -> HttpValue {
        id.map(HttpValue::String).unwrap_or(HttpValue::Null)
    }
    #[Get("all")]
    fn getAll(&self, #[signed_cookies] all: HttpValue) -> HttpValue {
        all
    }
}
#[derive(Default)]
#[Module(controllers=[SignedCookieController])]
struct SignedCookieModule;
#[test]
fn signed_cookie_macro_uses_adapter_fallback_and_fails_closed_without_config() {
    let app = app::<SignedCookieModule>();
    let mut request = HttpRequest::new("GET", "/cookie/id");
    request.setHeader("cookie", "id=raw-untrusted");
    let result = block_on(app.dispatch(request)).unwrap();
    assert_eq!(result.status, Some(500));
    let mut request = HttpRequest::new("GET", "/cookie/id");
    request.signedCookies = Some(std::collections::BTreeMap::from([(
        "id".into(),
        HttpValue::from("trusted-middleware"),
    )]));
    assert_eq!(
        value(&block_on(app.dispatch(request)).unwrap()),
        HttpValue::from("trusted-middleware")
    );
    let mut request = HttpRequest::new("GET", "/cookie/all");
    request.signedCookies = Some(std::collections::BTreeMap::from([
        ("id".into(), HttpValue::from("trusted")),
        ("bad".into(), HttpValue::Bool(false)),
    ]));
    assert_eq!(
        value(&block_on(app.dispatch(request)).unwrap()),
        HttpValue::Object(std::collections::BTreeMap::from([(
            "id".into(),
            HttpValue::from("trusted")
        )]))
    );
    block_on(app.close()).unwrap();
}
#[test]
fn signed_cookie_factory_options_and_response_adapter_are_application_local() {
    use nest_core::helpers::cookies::{
        cookie_signer::CookieOptions, serialize_cookie::CookieSerializeOptions,
    };
    use nest_core::router::router_execution_context::RouterExecutionContext;
    let adapter = Arc::new(MemoryHttpAdapter);
    let create = |secret: &str| {
        block_on(NestFactory::create(
            &SignedCookieModule::definition(),
            NestFactoryOptions {
                cookies: Some(CookieOptions {
                    secret: secret.into(),
                }),
                ..Default::default()
            },
            adapter.clone(),
        ))
        .unwrap()
    };
    let one = create("one");
    let two = create("two");
    let response = RouterExecutionContext::emptyResponse();
    let options = CookieSerializeOptions {
        signed: true,
        secure: true,
        httpOnly: true,
        path: Some("/".into()),
        ..Default::default()
    };
    one.setCookie(&response, "id", "a.b.é", &options).unwrap();
    one.setCookie(&response, "plain", "hello", &Default::default())
        .unwrap();
    one.clearCookie(&response, "old", &options).unwrap();
    let headers = response.lock().unwrap().headers["set-cookie"].clone();
    assert_eq!(headers.len(), 3);
    assert!(headers[2].contains("Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT"));
    assert!(!headers[2].contains("s%3A"));
    let cookie = headers[0].split(';').next().unwrap();
    let mut request = HttpRequest::new("GET", "/cookie/id");
    request.setHeader("cookie", cookie);
    assert_eq!(
        value(&block_on(one.dispatch(request)).unwrap()),
        HttpValue::from("a.b.é")
    );
    let mut request = HttpRequest::new("GET", "/cookie/id");
    request.setHeader("cookie", cookie);
    assert_eq!(
        value(&block_on(two.dispatch(request)).unwrap()),
        HttpValue::Null
    );
    assert!(
        one.setCookie(&response, "bad\r\nname", "v", &options)
            .is_err()
    );
    assert_eq!(response.lock().unwrap().headers["set-cookie"].len(), 3);
    block_on(one.close()).unwrap();
    block_on(two.close()).unwrap();
}

mod forward_ref_tests {
    use super::*;
    use nest_core::ForwardRef;
    struct First {
        second: ForwardRef<Second>,
    }
    #[Injectable]
    impl First {
        #[Inject]
        fn new(second: ForwardRef<Second>) -> Self {
            Self { second }
        }
    }
    struct Second {
        first: Arc<First>,
    }
    #[Injectable]
    impl Second {
        #[Inject]
        fn new(first: Arc<First>) -> Self {
            Self { first }
        }
    }
    #[Module(providers = [First, Second])]
    #[derive(Default)]
    struct CyclicModule;
    #[test]
    fn forward_ref_singleton_cycle_single_and_multi_worker() {
        for workers in [1, 8] {
            let app = block_on(NestFactory::createApplicationContext(
                &CyclicModule::definition(),
                NestFactoryOptions {
                    workers,
                    ..Default::default()
                },
            ))
            .unwrap();
            let first = app
                .get(&InjectionToken::of::<First>(), None)
                .unwrap()
                .one()
                .unwrap()
                .downcast::<First>()
                .unwrap();
            let second = app
                .get(&InjectionToken::of::<Second>(), None)
                .unwrap()
                .one()
                .unwrap()
                .downcast::<Second>()
                .unwrap();
            assert!(Arc::ptr_eq(&second.first, &first));
            assert!(Arc::ptr_eq(&first.second.get().unwrap(), &second));
            std::thread::scope(|s| {
                for _ in 0..8 {
                    s.spawn(|| {
                        for _ in 0..100 {
                            assert!(Arc::ptr_eq(&first.second.get().unwrap(), &second));
                        }
                    });
                }
            });
            block_on(app.close(None)).unwrap();
            let weak = Arc::downgrade(&second);
            drop(second);
            drop(app);
            assert!(first.second.get().is_err());
            assert!(weak.upgrade().is_none());
        }
    }
    #[derive(Default)]
    #[Injectable(scope = "REQUEST")]
    struct Scoped;
    struct ScopedOwner(ForwardRef<Scoped>);
    #[Injectable]
    impl ScopedOwner {
        #[Inject]
        fn new(target: ForwardRef<Scoped>) -> Self {
            Self(target)
        }
    }
    #[Module(providers = [ScopedOwner, Scoped])]
    #[derive(Default)]
    struct ScopeModule;
    #[test]
    fn forward_ref_request_scope_resolves_after_bootstrap() {
        use nest_core::injector::instance_wrapper::ContextId;
        let app = block_on(NestFactory::createApplicationContext(
            &ScopeModule::definition(),
            NestFactoryOptions::embedded(),
        ))
        .unwrap();
        assert!(app.get(&InjectionToken::of::<ScopedOwner>(), None).is_err());
        let first = ContextId::new();
        let second = ContextId::new();
        let resolve = |context: &ContextId| {
            block_on(app.resolve(
                &InjectionToken::of::<ScopedOwner>(),
                Some(context.clone()),
                None,
            ))
            .unwrap()
            .one()
            .unwrap()
            .downcast::<ScopedOwner>()
            .unwrap()
        };
        let a = resolve(&first);
        let b = resolve(&second);
        assert!(!Arc::ptr_eq(&a.0.get().unwrap(), &b.0.get().unwrap()));
        assert!(Arc::ptr_eq(&a, &resolve(&first)));
        drop(first);
        assert!(a.0.get().is_err());
        assert!(b.0.get().is_ok());
        block_on(app.close(None)).unwrap();
    }
    struct Early {
        target: ForwardRef<Early>,
    }
    #[Injectable]
    impl Early {
        #[Inject]
        fn new(target: ForwardRef<Early>) -> Self {
            assert!(target.get().err().unwrap().contains("not initialized"));
            Self { target }
        }
    }
    #[Module(providers = [Early])]
    #[derive(Default)]
    struct EarlyModule;
    #[test]
    fn forward_ref_self_reference_fails_early_but_resolves_after_init() {
        let app = block_on(NestFactory::createApplicationContext(
            &EarlyModule::definition(),
            Default::default(),
        ))
        .unwrap();
        let early = app
            .get(&InjectionToken::of::<Early>(), None)
            .unwrap()
            .one()
            .unwrap()
            .downcast::<Early>()
            .unwrap();
        assert!(Arc::ptr_eq(&early, &early.target.get().unwrap()));
        block_on(app.close(None)).unwrap();
    }
}

mod forward_ref_property_tests {
    use super::*;
    use nest_core::ForwardRef;
    use std::sync::Mutex;
    #[derive(Default)]
    struct A {
        b: Mutex<Option<ForwardRef<B>>>,
    }
    #[Injectable]
    impl A {
        #[InjectProperty]
        fn set_b(&self, value: ForwardRef<B>) {
            *self.b.lock().unwrap() = Some(value);
        }
    }
    struct B {
        a: Arc<A>,
        missing: Option<ForwardRef<Missing>>,
    }
    struct Missing;
    #[Injectable]
    impl B {
        #[Inject]
        fn new(a: Arc<A>, #[Optional] missing: Option<ForwardRef<Missing>>) -> Self {
            Self { a, missing }
        }
    }
    #[Module(providers = [A, B])]
    #[derive(Default)]
    struct Cycle;
    #[test]
    fn forward_ref_property_and_optional_constructor_share_existing_container() {
        for workers in [1, 8] {
            let app = block_on(NestFactory::createApplicationContext(
                &Cycle::definition(),
                NestFactoryOptions {
                    workers,
                    ..Default::default()
                },
            ))
            .unwrap();
            let a = app
                .get(&InjectionToken::of::<A>(), None)
                .unwrap()
                .one()
                .unwrap()
                .downcast::<A>()
                .unwrap();
            let b = app
                .get(&InjectionToken::of::<B>(), None)
                .unwrap()
                .one()
                .unwrap()
                .downcast::<B>()
                .unwrap();
            assert!(Arc::ptr_eq(&a, &b.a));
            assert!(Arc::ptr_eq(
                &b,
                &a.b.lock().unwrap().as_ref().unwrap().get().unwrap()
            ));
            assert!(b.missing.is_none());
            block_on(app.close(None)).unwrap();
        }
    }
}

// CP13: RouterModule uses dynamic module imports; no separate decorator registry.
#[derive(Default)]
struct MountedController;
#[Controller("items")]
impl MountedController {
    #[Get]
    #[Version("1")]
    fn v1(&self) -> String {
        "one".into()
    }
    #[Get]
    #[Version("2")]
    fn v2(&self) -> String {
        "two".into()
    }
}
#[Module(controllers = [MountedController])]
#[derive(Default)]
struct MountedModule;
fn mount_definition(
    path: &str,
) -> nest_core::interfaces::module_definition_interface::ModuleDefinition {
    use nest_core::router::{
        interfaces::routes_interface::RouteTreeEntry, router_module::RouterModule,
    };
    RouterModule::register(&vec![RouteTreeEntry {
        path: path.into(),
        module: Some(InjectionToken::of::<MountedModule>()),
        children: vec![],
    }])
    .unwrap()
}
#[Module(imports = [MountedModule], dynamic_imports = [mount_definition("admin")])]
#[derive(Default)]
struct MountedRoot;
#[Module(imports = [MountedModule], dynamic_imports = [mount_definition("public")])]
#[derive(Default)]
struct OtherMountedRoot;
#[test]
fn router_module_dynamic_mounts_and_custom_versions_are_application_local() {
    let app = block_on(NestFactory::create(
        &MountedRoot::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let other = block_on(NestFactory::create(
        &OtherMountedRoot::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    app.getConfig().enableVersioning(VersioningOptions {
        strategy: VersioningType::custom(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            vec!["2".into(), "1".into()]
        }),
        defaultVersion: vec![],
    });
    other.getConfig().enableVersioning(VersioningOptions {
        strategy: VersioningType::UriPrefix(Some("release-".into())),
        defaultVersion: vec![],
    });
    let response = block_on(app.dispatch(HttpRequest::new("GET", "/admin/items"))).unwrap();
    assert_eq!(response.status, Some(200));
    assert_eq!(value(&response), HttpValue::from("two"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let response =
        block_on(other.dispatch(HttpRequest::new("GET", "/release-1/public/items"))).unwrap();
    assert_eq!(response.status, Some(200));
    assert_eq!(value(&response), HttpValue::from("one"));
    assert_eq!(
        block_on(other.dispatch(HttpRequest::new("GET", "/release-1/admin/items")))
            .unwrap()
            .status,
        Some(404)
    );
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/public/items")))
            .unwrap()
            .status,
        Some(404)
    );
    block_on(app.close()).unwrap();
    block_on(other.close()).unwrap();
}

// CP14: native instrumentation applies to the existing macro-generated constructors.
#[derive(Default)]
struct InstrumentedService(usize);
#[Injectable]
impl InstrumentedService {}
struct InstrumentedController {
    service: Arc<InstrumentedService>,
}
#[Controller("instrumented")]
impl InstrumentedController {
    #[Inject]
    fn new(service: Arc<InstrumentedService>) -> Self {
        Self { service }
    }
    #[Get]
    fn value(&self) -> String {
        self.service.0.to_string()
    }
}
#[Module(providers = [InstrumentedService], controllers = [InstrumentedController])]
#[derive(Default)]
struct InstrumentedRoot;
#[test]
fn instrumentation_reaches_macro_generated_providers_and_controller() {
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let mut options = NestFactoryOptions::default();
    options.context = options
        .context
        .withInstanceDecorator(Arc::new(move |instance| {
            if instance.downcast_ref::<InstrumentedService>().is_some() {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(InstrumentedService(99)) as Instance)
            } else {
                Ok(instance)
            }
        }));
    let app = block_on(NestFactory::create(
        &InstrumentedRoot::definition(),
        options,
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    let response = block_on(app.dispatch(HttpRequest::new("GET", "/instrumented"))).unwrap();
    assert_eq!(response.status, Some(200));
    assert_eq!(value(&response), HttpValue::from("99"));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    block_on(app.close()).unwrap();
}

// CP15: lifecycle conventions, explicit decorators and temporary request-scoped create.
#[derive(Default)]
struct ConventionHooks {
    events: std::sync::Mutex<Vec<String>>,
}
#[allow(non_snake_case)]
#[Injectable]
impl ConventionHooks {
    fn onModuleInit(&self) {
        self.events.lock().unwrap().push("init".into());
    }
    async fn onApplicationBootstrap(&self) -> Result<(), String> {
        self.events.lock().unwrap().push("bootstrap".into());
        Ok(())
    }
    #[OnModuleDestroy]
    fn explicit_destroy(&self) {
        self.events.lock().unwrap().push("destroy".into());
    }
    fn beforeApplicationShutdown(&self, signal: Option<String>) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("before:{}", signal.unwrap_or_default()));
        Err("convention shutdown failure".into())
    }
    async fn onApplicationShutdown(&self, signal: Option<String>) {
        self.events
            .lock()
            .unwrap()
            .push(format!("shutdown:{}", signal.unwrap_or_default()));
    }
}
#[derive(Default)]
struct DisabledConvention(AtomicUsize);
#[allow(non_snake_case)]
#[Injectable(lifecycle = false)]
impl DisabledConvention {
    fn onModuleInit(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
struct TemporaryRequest(Arc<ConventionHooks>);
#[Injectable(scope = REQUEST)]
impl TemporaryRequest {
    #[Inject]
    fn new(hooks: Arc<ConventionHooks>) -> Self {
        Self(hooks)
    }
}
#[derive(Default)]
#[Module(providers=[ConventionHooks,DisabledConvention])]
struct ConventionRoot;
#[test]
fn convention_hooks_work_with_explicit_hooks_and_module_ref_create() {
    use nest_core::injector::module_ref::ModuleRef;
    use nest_core::interfaces::module_definition_interface::NativeInjectable;
    let captured = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let output = captured.clone();
    let mut options = NestFactoryOptions::default();
    options.context.logger.sink = Some(Arc::new(move |message| {
        output.lock().unwrap().push(message.into())
    }));
    let app = block_on(NestFactory::createApplicationContext(
        &ConventionRoot::definition(),
        options,
    ))
    .unwrap();
    let hooks = app
        .get(&InjectionToken::of::<ConventionHooks>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<ConventionHooks>()
        .unwrap();
    let disabled = app
        .get(&InjectionToken::of::<DisabledConvention>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<DisabledConvention>()
        .unwrap();
    assert_eq!(disabled.0.load(Ordering::SeqCst), 0);
    disabled.onModuleInit();
    assert_eq!(disabled.0.load(Ordering::SeqCst), 1);
    let module = app
        .container()
        .getModuleByKey(&app.selectedModuleKey())
        .unwrap();
    let reference = ModuleRef::new(app.container(), &module);
    let temporary = block_on(reference.create(TemporaryRequest::provider(), None))
        .unwrap()
        .downcast::<TemporaryRequest>()
        .unwrap();
    assert!(Arc::ptr_eq(&temporary.0, &hooks));
    app.useSingleShutdown().unwrap();
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                assert_eq!(
                    block_on(app.close(Some("SIGTERM".into()))).unwrap_err(),
                    "convention shutdown failure",
                );
            });
        }
    });
    assert_eq!(
        *hooks.events.lock().unwrap(),
        vec![
            "init",
            "bootstrap",
            "destroy",
            "before:SIGTERM",
            "shutdown:SIGTERM"
        ]
    );
    assert_eq!(
        captured
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.contains("convention shutdown failure"))
            .count(),
        1
    );
}

#[derive(Default)]
struct GenericHelperProvider;
#[nest_core::Injectable]
impl GenericHelperProvider {
    pub fn identity<T: Clone>(&self, value: T) -> T {
        value.clone()
    }
    pub fn with_const<const N: usize>(&self) -> usize {
        N
    }
    fn map<T, U>(&self, value: T, f: impl FnOnce(T) -> U) -> U {
        f(value)
    }
}
#[test]
fn macro_keeps_unrelated_generic_and_const_generic_helpers() {
    use nest_core::interfaces::module_definition_interface::NativeInjectable;
    let provider = GenericHelperProvider;
    assert_eq!(provider.identity(String::from("ok")), "ok");
    assert_eq!(provider.with_const::<7>(), 7);
    assert_eq!(provider.map(2, |v| v * 3), 6);
    let metadata = GenericHelperProvider::provider();
    assert_eq!(
        metadata.registration.token,
        nest_core::injector::instance_wrapper::InjectionToken::of::<GenericHelperProvider>()
    );
}

#[test]
fn root_barrel_exposes_native_framework_contracts() {
    use nest_core::{
        AbstractHttpAdapter, BaseExceptionFilter, ContextOptions, ExternalContextCreator,
        GraphInspector, HttpAdapterHost, LazyModuleLoader, MiddlewareBuilder, NestContainer,
        NestMiddleware, NestModule, PartialGraphHost, RouterModule, SerializedGraph,
    };
    fn type_contract<T: ?Sized>() {}
    type_contract::<dyn AbstractHttpAdapter>();
    type_contract::<dyn NestMiddleware>();
    type_contract::<dyn NestModule>();
    type_contract::<BaseExceptionFilter>();
    type_contract::<ContextOptions>();
    type_contract::<ExternalContextCreator>();
    type_contract::<GraphInspector>();
    type_contract::<HttpAdapterHost>();
    type_contract::<LazyModuleLoader>();
    type_contract::<MiddlewareBuilder>();
    type_contract::<NestContainer>();
    type_contract::<PartialGraphHost>();
    type_contract::<RouterModule>();
    type_contract::<SerializedGraph>();
}

#[test]
fn middleware_body_updates_reach_the_next_handler_and_body_binding() {
    let app = app::<Root>();
    app.getConfig().enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec![],
    });
    app.useMiddleware(vec![
        Arc::new(|req, _, next| {
            if let HttpValue::String(value) = &req.body {
                req.setBody(HttpValue::from(value.trim()));
            }
            next()
        }),
        Arc::new(|req, _, next| {
            assert_eq!(req.body, HttpValue::from("message"));
            assert_eq!(req.rawBody, b"  message  ");
            req.setBody(HttpValue::from("updated"));
            next()
        }),
    ]).unwrap();
    let mut req = HttpRequest::new("POST", "/v2/hello/echo");
    req.body = HttpValue::from("  message  ");
    req.rawBody = b"  message  ".to_vec();
    let response = block_on(app.dispatch(req)).unwrap();
    assert_eq!(response.status, Some(202));
    assert_eq!(value(&response), HttpValue::from("updated"));
    block_on(app.close()).unwrap();
}
