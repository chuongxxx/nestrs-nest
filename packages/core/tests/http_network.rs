//! CP09 network integration fixtures: real loopback sockets, not the memory adapter.
#![allow(non_snake_case)]
use nest_core::adapters::{HttpRequest, HttpValue, ResponseRef};
use nest_core::interfaces::module_definition_interface::NativeModule;
use nest_core::router::streaming_body::{BodySource, ChunkFuture, StreamingBody};
use nest_core::{
    Controller, HttpServerOptions, Injectable, Json, Module, NestApplication, NestFactory,
    NestFactoryOptions,
};
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    task::JoinSet,
    time::{sleep, timeout},
};

struct AsyncService;
#[Injectable]
impl AsyncService {
    #[Inject]
    async fn new() -> Self {
        sleep(Duration::from_millis(5)).await;
        Self
    }
}
#[derive(Serialize, Deserialize)]
struct Dto {
    name: String,
    count: u32,
}
struct Api {
    service: Arc<AsyncService>,
}
#[Controller("api")]
impl Api {
    #[Inject]
    fn new(service: Arc<AsyncService>) -> Self {
        Self { service }
    }
    #[Post("echo")]
    fn echo(&self, #[Body(json)] dto: Dto) -> Json<Dto> {
        assert!(Arc::strong_count(&self.service) >= 1);
        Json(dto)
    }
    #[Post("wrapped")]
    fn wrapped(&self, #[Body] dto: Json<Dto>) -> Json<Dto> {
        dto
    }
    #[Post("property")]
    fn property(&self, #[Body(json, "payload")] dto: Arc<Dto>) -> Json<serde_json::Value> {
        Json(serde_json::json!({"name": dto.name, "count": dto.count}))
    }
    #[Get("query")]
    fn query(&self, #[Query("x")] x: HttpValue) -> HttpValue {
        x
    }
    #[Post("form")]
    fn form(&self, #[Body] body: HttpValue) -> HttpValue {
        body
    }
    #[Post("raw")]
    fn raw(&self, #[RawBody] raw: Vec<u8>) -> Vec<u8> {
        raw
    }
    #[Get("cookies")]
    fn cookies(&self, #[Res(passthrough)] response: ResponseRef) -> String {
        response
            .lock()
            .unwrap()
            .headers
            .insert("set-cookie".into(), vec!["a=1".into(), "b=2".into()]);
        "ok".into()
    }
    #[Get("failure")]
    fn failure(&self) -> Result<String, String> {
        Err("Invalid JSON parameter at index 0".into())
    }
}
#[derive(Default)]
struct Tenant;
#[Controller(path = "tenant", host = ":tenant.example.com")]
impl Tenant {
    #[Get]
    fn tenant(&self, #[HostParam("tenant")] tenant: String) -> String {
        tenant
    }
}
static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
struct Scoped {
    request: Arc<HttpRequest>,
    id: usize,
}
#[Controller(path="scoped",scope=REQUEST)]
impl Scoped {
    #[Inject]
    fn new(#[Inject("REQUEST")] request: Arc<HttpRequest>) -> Self {
        Self {
            request,
            id: NEXT_ID.fetch_add(1, Ordering::SeqCst),
        }
    }
    #[Get(":id")]
    async fn get(&self, #[Req] request: Arc<HttpRequest>, #[Param("id")] id: String) -> String {
        assert!(Arc::ptr_eq(&request, &self.request));
        sleep(Duration::from_millis(10)).await;
        format!("{id}:{}", self.id)
    }
    #[Get("stream")]
    fn stream(&self) -> StreamingBody {
        StreamingBody::new(RequestStream {
            request: Arc::downgrade(&self.request),
            step: 0,
        })
    }
}
struct RequestStream {
    request: Weak<HttpRequest>,
    step: usize,
}
impl BodySource for RequestStream {
    fn next(&mut self) -> ChunkFuture<'_> {
        Box::pin(async move {
            self.step += 1;
            match self.step {
                1 => Ok(Some(HttpValue::from("first"))),
                2 => {
                    sleep(Duration::from_millis(10)).await;
                    assert!(
                        self.request.upgrade().is_some(),
                        "request scope released before stream ended"
                    );
                    Ok(Some(HttpValue::from("second")))
                }
                _ => Ok(None),
            }
        })
    }
    fn cancel(&mut self) {}
}
#[Module(providers=[AsyncService], controllers=[Api,Tenant,Scoped])]
#[derive(Default)]
struct Root;
async fn app() -> NestApplication {
    let app = NestFactory::createHttp(
        &Root::definition(),
        NestFactoryOptions {
            workers: 4,
            rawBody: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    app.getConfig().setRouteResolutionStrategy(Some(
        nest_core::application_config::RouteResolutionStrategy::Specificity,
    ));
    app
}
async fn send(
    addr: SocketAddr,
    method: &str,
    path: &str,
    host: &str,
    kind: &str,
    body: &str,
) -> (String, String) {
    timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let raw = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Type: {kind}\r\nContent-Length: {}\r\n\r\n{body}",body.len());
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let response = String::from_utf8(response).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        (headers.into(),body.into())
    }).await.expect("network fixture timed out")
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socket_json_dto_and_protocol_errors() {
    let app = app().await;
    let addr = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    assert_eq!(app.getUrl().await.unwrap(), format!("http://{addr}"));
    assert_eq!(app.host().await, Some(addr.ip().to_string()));
    assert!(app.listenWithHost(0, "127.0.0.1").await.is_err());
    let data = r#"{"name":"Ada","count":3}"#;
    for path in ["/api/echo", "/api/wrapped", "/api/property"] {
        let payload = if path.ends_with("property") {
            format!(r#"{{"payload":{data}}}"#)
        } else {
            data.into()
        };
        let (h, b) = send(
            addr,
            "POST",
            path,
            "localhost",
            "application/json",
            &payload,
        )
        .await;
        assert!(h.starts_with("HTTP/1.1 201"), "{h} {b}");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&b).unwrap(),
            serde_json::from_str::<serde_json::Value>(data).unwrap()
        );
    }
    for body in ["{", r#"{"name":42}"#] {
        let (h, _) = send(
            addr,
            "POST",
            "/api/echo",
            "localhost",
            "application/json",
            body,
        )
        .await;
        assert!(h.starts_with("HTTP/1.1 400"), "{h}");
    }
    let (h, _) = send(addr, "GET", "/api/failure", "localhost", "", "").await;
    assert!(h.starts_with("HTTP/1.1 500"), "{h}");
    let (_, b) = send(
        addr,
        "GET",
        "/api/query?x=a+b&x=%C3%A9",
        "localhost",
        "",
        "",
    )
    .await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&b).unwrap(),
        serde_json::json!(["a b", "é"])
    );
    let (_, b) = send(
        addr,
        "POST",
        "/api/form",
        "localhost",
        "application/x-www-form-urlencoded",
        "a=1&a=2",
    )
    .await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&b).unwrap(),
        serde_json::json!({"a":["1","2"]})
    );
    let (_, b) = send(
        addr,
        "POST",
        "/api/raw",
        "localhost",
        "application/octet-stream",
        "abc",
    )
    .await;
    assert_eq!(b, "abc");
    let (h, _) = send(addr, "GET", "/api/cookies", "localhost", "", "").await;
    assert_eq!(
        h.lines().filter(|l| l.starts_with("set-cookie:")).count(),
        2
    );
    app.close().await.unwrap();
    assert!(app.getHttpAddress().await.is_none());
    assert!(TcpStream::connect(addr).await.is_err());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socket_host_and_bounded_body() {
    let app = app().await;
    let addr = app
        .listenWithOptions(
            0,
            "127.0.0.1",
            HttpServerOptions {
                maxBodyBytes: 16,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (h, b) = send(addr, "GET", "/tenant", "alice.example.com:8080", "", "").await;
    assert!(h.starts_with("HTTP/1.1 200"));
    assert_eq!(b, "alice");
    let (h, b) = send(
        addr,
        "GET",
        "/tenant?q=one%20two&q=three",
        "other.test",
        "",
        "",
    )
    .await;
    assert!(h.starts_with("HTTP/1.1 404"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&b).unwrap(),
        serde_json::json!({
            "message": "Cannot GET /tenant?q=one%20two&q=three",
            "error": "Not Found",
            "statusCode": 404,
        })
    );
    let (h, _) = send(
        addr,
        "POST",
        "/api/raw",
        "localhost",
        "text/plain",
        "12345678901234567",
    )
    .await;
    assert!(h.starts_with("HTTP/1.1 413"));
    app.close().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn socket_eight_requests_and_stream_context() {
    let app = app().await;
    let addr = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    let mut requests = JoinSet::new();
    for i in 0..8 {
        requests.spawn(async move {
            let (h, b) = send(addr, "GET", &format!("/scoped/{i}"), "localhost", "", "").await;
            assert!(h.starts_with("HTTP/1.1 200"));
            assert!(b.starts_with(&format!("{i}:")));
            b.split_once(':').unwrap().1.parse::<usize>().unwrap()
        });
    }
    let mut ids = std::collections::HashSet::new();
    while let Some(result) = requests.join_next().await {
        assert!(ids.insert(result.unwrap()));
    }
    assert_eq!(ids.len(), 8);
    let (h, b) = send(addr, "GET", "/scoped/stream", "localhost", "", "").await;
    assert!(h.starts_with("HTTP/1.1 200"), "{h}");
    assert!(b.contains("first") && b.contains("second"), "{b}");
    let (_, b) = send(addr, "HEAD", "/scoped/stream", "localhost", "", "").await;
    assert!(b.is_empty());
    app.close().await.unwrap();
}

static LAZY_COUNT: AtomicUsize = AtomicUsize::new(0);
struct LazyService;
#[Injectable]
impl LazyService {
    #[Inject]
    async fn new() -> Self {
        sleep(Duration::from_millis(10)).await;
        LAZY_COUNT.fetch_add(1, Ordering::SeqCst);
        Self
    }
}
#[Module(providers=[LazyService])]
#[derive(Default)]
struct Lazy;
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_lazy_loaders_share_one_initialization() {
    use nest_core::injector::{
        instance_wrapper::InjectionToken, lazy_module_loader::LazyModuleLoader,
    };
    let app = app().await;
    let container = app.getApplicationContext().container();
    let one = LazyModuleLoader::new(container, 4);
    let two = LazyModuleLoader::new(container, 4);
    let (a, b) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            one.load(|| async { Ok(Lazy::definition()) }, Default::default()),
            two.load(|| async { Ok(Lazy::definition()) }, Default::default())
        )
    })
    .await
    .unwrap();
    let token = InjectionToken::of::<LazyService>();
    let a = a
        .unwrap()
        .get(&token, Default::default())
        .unwrap()
        .one()
        .unwrap();
    let b = b
        .unwrap()
        .get(&token, Default::default())
        .unwrap()
        .one()
        .unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(LAZY_COUNT.load(Ordering::SeqCst), 1);
    app.close().await.unwrap();
}

#[tokio::test]
async fn listen_string_ports_callback_and_stream_completion_are_ordered() {
    let app = app().await;
    let server = app.getHttpServer().unwrap();
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let prepared = events.clone();
    app.setOnResponsePrepared(Some(Arc::new(move |_,_| prepared.lock().unwrap().push("ready"))));
    let finished = events.clone();
    app.setOnResponseHook(Some(Arc::new(move |req,_| {
        if req.path == "/scoped/stream" { finished.lock().unwrap().push("finish"); }
    })));
    assert!(app.listenWithCallback("65536",None,||panic!("invalid port")).await.is_err());
    let address = app.httpAdapter().listenWithCallback("0",Some("127.0.0.1"),||events.lock().unwrap().push("bound")).await.unwrap();
    assert_eq!(app.getHttpAddress().await,Some(address));
    assert!(Arc::ptr_eq(&server, &app.getHttpServer().unwrap()));
    let (h, body) = send(address,"GET","/scoped/stream","localhost","","").await;
    assert!(h.starts_with("HTTP/1.1 200"),"{h}");
    assert!(body.contains("first") && body.contains("second"));
    app.close().await.unwrap();
    assert_eq!(*events.lock().unwrap(),["bound","ready","finish"]);
}

#[tokio::test]
async fn explicit_parser_uses_first_matching_type_limit_and_middleware_boundary() {
    use nest_core::adapters::BodyParserType;
    let app = NestFactory::createHttp(&Root::definition(), NestFactoryOptions {
        bodyParser: false, rawBody: true, ..Default::default()
    }).await.unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let before = count.clone();
    app.r#use(Arc::new(move |_,_,next| { before.fetch_add(1,Ordering::SeqCst); next() })).unwrap();
    let media = "application/x-test";
    app.useBodyParserFor(BodyParserType::Json,Some(media),Some(32)).unwrap()
        .useBodyParserFor(BodyParserType::Raw,Some(media),None).unwrap();
    let after = count.clone();
    app.r#use(Arc::new(move |_,_,next| { after.fetch_add(10,Ordering::SeqCst); next() })).unwrap();
    let addr = app.listenWithHost("0","127.0.0.1").await.unwrap();
    for (data,status) in [("{","400"),("123456789012345678901234567890123","413"),(r#"{"name":"ok","count":2}"#,"201")] {
        let (h,body) = send(addr,"POST","/api/echo","localhost",media,data).await;
        assert!(h.starts_with(&format!("HTTP/1.1 {status}")),"{h} {body}");
    }
    assert_eq!(count.load(Ordering::SeqCst),13);
    app.close().await.unwrap();
}

#[derive(Deserialize, Clone)]
struct CoreHttpParityCase {
    method: String,
    path: String,
    request: Option<String>,
    charset: Option<String>,
    status: u16,
    filter: Option<String>,
    response: serde_json::Value,
}

#[derive(Default)]
struct CoreHttpParityController;
#[Controller]
impl CoreHttpParityController {
    #[Post("parse")]
    fn parse(&self, #[Body] value: HttpValue) -> HttpValue {
        value
    }
}
#[Module(controllers = [CoreHttpParityController])]
#[derive(Default)]
struct CoreHttpParityModule;

fn marked_exception_filter<T: Send + Sync + 'static>(
    name: &'static str,
) -> nest_core::router::interfaces::exceptions_filter_interface::SelectedExceptionFilter {
    use nest_core::router::interfaces::exceptions_filter_interface::{
        ExceptionFilterSelector, SelectedExceptionFilter,
    };
    SelectedExceptionFilter {
        selector: ExceptionFilterSelector::forType::<T>(),
        func: Arc::new(move |_, _, response| {
            Box::pin(async move {
                response
                    .lock()
                    .unwrap()
                    .headers
                    .insert("x-parity-filter".into(), vec![name.to_owned()]);
                // Same default response as the reference filter calling super.catch().
                Ok(false)
            })
        }),
    }
}

async fn run_core_http_parity(workers: usize, repeat: usize) {
    let app = NestFactory::createHttp(
        CoreHttpParityModule::definition(),
        NestFactoryOptions {
            workers,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    app.useGlobalSelectedFilters(vec![
        marked_exception_filter::<nest_common::HttpException>("HttpException"),
        marked_exception_filter::<nest_common::BadRequestException>("BadRequestException"),
        marked_exception_filter::<nest_common::NotFoundException>("NotFoundException"),
    ]);
    let addr = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    let cases = serde_json::from_str::<Vec<CoreHttpParityCase>>(include_str!(
        "fixtures/core_http_parity.json"
    ))
    .unwrap();
    let mut requests = JoinSet::new();
    for _ in 0..repeat {
        for case in cases.iter().cloned() {
            requests.spawn(async move {
                let content_type = match case.charset {
                    Some(ref charset) => format!("application/json; charset={charset}"),
                    None if case.request.is_some() => "application/json".into(),
                    None => String::new(),
                };
                let (headers, body) = send(
                    addr,
                    &case.method,
                    &case.path,
                    "localhost",
                    &content_type,
                    case.request.as_deref().unwrap_or(""),
                )
                .await;
                let context = (&case.method, &case.path, &case.request);
                assert_eq!(
                    headers
                        .split_whitespace()
                        .nth(1)
                        .and_then(|s| s.parse().ok()),
                    Some(case.status),
                    "{context:?}"
                );
                let mark = headers
                    .lines()
                    .filter_map(|l| l.split_once(':'))
                    .find_map(|(n, v)| n.eq_ignore_ascii_case("x-parity-filter").then(|| v.trim()));
                assert_eq!(mark, case.filter.as_deref(), "{context:?}");
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&body).unwrap(),
                    case.response,
                    "{context:?}"
                );
            });
        }
    }
    while let Some(result) = requests.join_next().await {
        result.unwrap();
    }
    app.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn express_error_and_filter_parity_over_concurrent_sockets() {
    run_core_http_parity(4, 4).await;
}

#[tokio::test(flavor = "current_thread")]
async fn express_error_and_filter_parity_on_one_worker() {
    run_core_http_parity(1, 1).await;
}
