use nest_common::{
    Catch, ConfigurableModuleHost, ConfigurableModuleTypes, ConsoleLogger, ConsoleLoggerOptions,
    ExceptionFilterClass, HttpError, HttpRequest, HttpResponse, HttpResponseWriter as Writer,
    HttpServer as Server, INestApplication as App, INestApplicationContext as Context,
    INestMicroservice as Micro, ITransportServer, MiddlewareConsumer, NestMiddleware, ResponseRef,
    WebSocketAdapter, WsMessageHandler,
    contracts::middleware::{MiddlewareFuture, MiddlewareNext},
    interfaces::{MiddlewareConfigProxy, WsClientCallback, WsTransform},
};
use nest_core::{
    Module, NativeTransport, NestApplicationContext, NestFactory, NestFactoryOptions,
    adapters::{HyperHttpAdapter, StreamFuture},
    interfaces::module_definition_interface::NativeModule,
};
use std::{
    any::TypeId,
    sync::{Arc, Mutex},
};

#[Module()]
#[derive(Default)]
struct Root;

struct Filter;
#[Catch(409, 409, std::io::Error)]
impl ExceptionFilterClass for Filter {
    fn catch(
        self: Arc<Self>,
        error: HttpError,
        _: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> nest_common::contracts::exception_filter::FilterFuture {
        Box::pin(async move {
            response.lock().unwrap().status = Some(error.status());
            Ok(true)
        })
    }
}
#[tokio::test]
async fn catch_selectors_and_external_contexts() {
    use nest_common::{ExecutionContextHost, Instance, RpcExceptionFilter, WsExceptionFilter};
    let selector = nest_common::contracts::exception_filter::ExceptionFilterSelector {
        statuses: Filter::statuses(),
        types: Filter::exceptionTypes(),
    };
    assert_eq!(selector.statuses, [409]);
    assert_eq!(selector.types, [TypeId::of::<std::io::Error>()]);
    assert!(!selector.matches(&HttpError::new(400, "other")));
    let error = HttpError::new(409, "stale");
    assert!(selector.matches(&error));
    let response = ResponseRef::default();
    assert!(
        Arc::new(Filter)
            .catch(
                error,
                Arc::new(HttpRequest::new("POST", "/")),
                response.clone()
            )
            .await
            .unwrap()
    );
    assert_eq!(response.lock().unwrap().status, Some(409));
    let rpc: RpcExceptionFilter = Arc::new(|error, ctx| {
        Box::pin(async move {
            Ok(Some(
                Arc::new((error.status(), ctx.getType().to_owned())) as Instance
            ))
        })
    });
    let ws: WsExceptionFilter = rpc.clone();
    for (kind, callback) in [("rpc", rpc), ("ws", ws)] {
        let mut ctx = ExecutionContextHost::new(vec![], None, None);
        ctx.setType(kind);
        let value = callback(HttpError::new(403, "denied"), ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            value.downcast_ref::<(u16, String)>().unwrap(),
            &(403, kind.to_owned())
        );
    }
}

#[tokio::test]
async fn configurable_type_members_preserve_options_extras_and_factory() {
    type Host = ConfigurableModuleHost<u32, bool>;
    let value: <Host as ConfigurableModuleTypes>::OPTIONS_TYPE = (7, Some(true));
    let factory: <Host as ConfigurableModuleTypes>::OptionsFactoryInterface =
        Arc::new(move |_| Box::pin(async move { Ok(value.0) }));
    let (options, extras): <Host as ConfigurableModuleTypes>::ASYNC_OPTIONS_TYPE = (
        nest_common::ConfigurableModuleAsyncOptions {
            imports: vec![],
            inject: vec![],
            provideInjectionTokensFrom: vec![],
            providers: vec![],
            useFactory: factory,
        },
        value.1,
    );
    assert_eq!((options.useFactory)(vec![]).await.unwrap(), 7);
    assert_eq!(extras, Some(true));
}

#[test]
fn logger_respects_color_policy() {
    for (colors, json) in [(true, false), (false, false), (false, true)] {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let out = lines.clone();
        let logger = ConsoleLogger::new(ConsoleLoggerOptions {
            colors: Some(colors),
            json,
            writer: Some(Arc::new(move |_, line| {
                out.lock().unwrap().push(line.to_owned())
            })),
            ..Default::default()
        });
        logger.warn("warning");
        let output = lines.lock().unwrap();
        let enabled = colors && !json && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
        assert_eq!(output[0].contains("\x1b[33mwarning\x1b[39m"), enabled);
        if !enabled {
            assert!(!output[0].contains('\x1b'))
        }
    }
}

struct Mark(Arc<Mutex<Vec<String>>>);
impl NestMiddleware for Mark {
    fn r#use(
        self: Arc<Self>,
        req: Arc<HttpRequest>,
        _: ResponseRef,
        next: MiddlewareNext,
    ) -> MiddlewareFuture {
        self.0.lock().unwrap().push(req.path.clone());
        next()
    }
}
impl nest_core::NestModule for Mark {
    fn configure(
        &self,
        consumer: &mut nest_core::MiddlewareBuilder,
        _: nest_core::ModuleRef,
    ) -> Result<(), String> {
        use nest_core::middleware::builder::MiddlewareEntry;
        let mark = Arc::new(Mark(self.0.clone()));
        let entry = MiddlewareEntry::Callback(Arc::new(move |r, s, n| mark.clone().r#use(r, s, n)));
        let registration = MiddlewareConsumer::apply(consumer, [entry]);
        let registration = MiddlewareConfigProxy::exclude(
            registration,
            ("/health", nest_common::contracts::route_info::RouteInfo::new("/ready", Some("GET"))),
        );
        MiddlewareConfigProxy::forRoutes(registration, "*")?;
        Ok(())
    }
}

#[tokio::test]
async fn http_adapter_contract_and_middleware() {
    let app = NestFactory::create(
        &Root::definition(),
        NestFactoryOptions::embedded(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let selected = app.select(Root).await.unwrap();
    let ctx = App::getApplicationContext(&app);
    assert_eq!(selected.selectedModuleKey(), ctx.selectedModuleKey());
    Context::useLogger(ctx, None);
    drop(Context::enableShutdownHooks(ctx, &[]).unwrap());

    let container = ctx.container();
    let module = container.getModuleByKey(&ctx.selectedModuleKey()).unwrap();
    let mut builder = nest_core::MiddlewareBuilder::new();
    let mark = Arc::new(Mark(Default::default()));
    let config: &dyn nest_core::NestModule = mark.as_ref();
    nest_common::NestModule::configure(
        config,
        &mut builder,
        nest_core::ModuleRef::new(container, &module),
    )
    .unwrap();
    let configurations = builder.build();
    assert_eq!(configurations.len(), 1);
    let exclusions = &configurations[0].exclude;
    assert_eq!(exclusions.len(), 2);
    assert!(exclusions[0].matches(&HttpRequest::new("POST", "/health")).unwrap());
    assert!(exclusions[1].matches(&HttpRequest::new("GET", "/ready")).unwrap());
    assert!(!exclusions[1].matches(&HttpRequest::new("POST", "/ready")).unwrap());
    let adapter = App::getHttpAdapter(&app);
    assert!(Arc::ptr_eq(&adapter, &Server::getInstance(&app)));
    assert_eq!(
        Server::getRouteMatchingOptions(&app),
        adapter.getRouteMatchingOptions()
    );
    assert_eq!(Server::normalizePath(&app, "a//b/"), "/a/b");
    let request = Arc::new(HttpRequest::new("GET", "/probe"));
    assert_eq!(Server::getRequestUrl(&app, &request), "/probe");
    let pass: nest_common::contracts::middleware::Middleware = Arc::new(|_, _, next| next());
    Server::r#use(&app, pass.clone()).unwrap();
    App::r#use(&app, vec![pass.clone()]).unwrap();
    Server::createMiddlewareFactory(&app, "GET")("/probe", pass).unwrap();
    let m = mark.clone();
    let filtered = Server::applyVersionFilter(
        &app,
        Arc::new(move |r, s, n| m.clone().r#use(r, s, n)),
        vec![None],
        Default::default(),
    );
    filtered(
        request,
        ResponseRef::default(),
        Arc::new(|| Box::pin(async { Ok(()) })),
    )
    .await
    .unwrap();
    assert_eq!(*mark.0.lock().unwrap(), ["/probe"]);
    Server::registerParserMiddleware(&app, Default::default()).unwrap();
    Server::registerSecurityHook(&app, Arc::new(|_, _| Box::pin(async { Ok(()) }))).unwrap();
    Server::setNotFoundHandler(
        &app,
        Some(Arc::new(|_, res| {
            Box::pin(async move {
                res.lock().unwrap().status = Some(404);
                Ok(())
            })
        })),
    )
    .unwrap();
    Server::setErrorHandler(
        &app,
        Some(Arc::new(|err, _, res| {
            Box::pin(async move {
                res.lock().unwrap().status = Some(err.status());
                Ok(())
            })
        })),
    )
    .unwrap();
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests");
    Server::useStaticAssets(&app, &root, Default::default()).unwrap();
    Server::setBaseViewsDir(&app, root).unwrap();
    Server::setViewEngine(
        &app,
        Arc::new(|view, _| Box::pin(async move { Ok(format!("hello {view}")) })),
    )
    .unwrap();
    let response = Arc::new(Mutex::new(HttpResponse::default()));
    Server::render(&app, &response, "page", Arc::new(()))
        .await
        .unwrap();
    assert!(response.lock().unwrap().body.is_some());
    let empty = ResponseRef::default();
    Writer::end(&app, &empty).unwrap();
    assert!(empty.lock().unwrap().ended);
    App::enableVersioning(&app, Default::default());
    App::enableCsrfProtection(&app, Default::default()).unwrap();
    App::useSecurityHeaders(&app, &Default::default()).unwrap();
    App::useGlobalPipes(&app, vec![Arc::new(|v, _| Box::pin(async move { Ok(v) }))]);
    App::useGlobalInterceptors(&app, vec![Arc::new(|_, next| next())]);
    App::useGlobalFilters(
        &app,
        vec![
            nest_common::contracts::exception_filter::ExceptionFilterMetadata {
                statuses: vec![409],
                func: Arc::new(|_, _, _| Box::pin(async { Ok(true) })),
            },
        ],
    );
    assert_eq!(app.getConfig().getGlobalPipes().len(), 1);
    assert_eq!(app.getConfig().getGlobalInterceptors().len(), 1);
    assert_eq!(app.getConfig().getGlobalFilters().len(), 1);
    Server::init(&app).await.unwrap();
    assert!(std::ptr::eq(ctx, Context::init(ctx).await.unwrap()));
    assert!(App::getUrl(&app).await.is_err());
    let address = Server::listen(&app, 0, Some("127.0.0.1")).await.unwrap();
    assert_eq!(
        App::getUrl(&app).await.unwrap(),
        format!("http://{address}")
    );
    assert_ne!(address.port(), 0);
    assert!(Arc::ptr_eq(
        &Server::getHttpServer(&app).unwrap(),
        &App::getHttpServer(&app).unwrap()
    ));
    Server::close(&app).await.unwrap();
}

#[derive(Default)]
struct Driver(Mutex<Vec<&'static str>>);
impl NativeTransport for Driver {
    fn start(&self, _: NestApplicationContext) -> StreamFuture {
        self.0.lock().unwrap().push("start");
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> StreamFuture {
        self.0.lock().unwrap().push("stop");
        Box::pin(async { Ok(()) })
    }
}

#[derive(Default)]
struct Socket {
    connect: Mutex<Option<WsClientCallback<u32>>>,
    events: Mutex<Vec<String>>,
}
impl Socket {
    fn event(&self, e: impl Into<String>) {
        self.events.lock().unwrap().push(e.into());
    }
}
impl WebSocketAdapter<u16, u32, String> for Socket {
    fn create(&self, port: u16, options: Option<String>) -> Result<Arc<u16>, String> {
        assert_eq!(options.as_deref(), Some("/messages"));
        self.event("create");
        Ok(Arc::new(port))
    }
    fn bindClientConnect(&self, server: &u16, cb: WsClientCallback<u32>) -> Result<(), String> {
        assert_eq!(*server, 7777);
        cb(Arc::new(1));
        *self.connect.lock().unwrap() = Some(cb);
        Ok(())
    }
    fn bindClientDisconnect(&self, client: &u32, _: WsClientCallback<u32>) -> Result<(), String> {
        self.event(format!("disconnect:{client}"));
        Ok(())
    }
    fn closeClient(&self, client: &u32) -> Result<(), String> {
        self.event(format!("drop:{client}"));
        Ok(())
    }
    fn bindMessageHandlers(
        &self,
        client: &u32,
        handlers: Vec<WsMessageHandler>,
        _: WsTransform,
    ) -> Result<(), String> {
        if *client == 3 {
            return Err("binding failed".into());
        }
        self.event(format!("{}:{client}", handlers[0].message));
        Ok(())
    }
    fn close(&self, _: Arc<u16>) -> nest_common::interfaces::ApplicationFuture<'static, ()> {
        self.event("close");
        Box::pin(async { Ok(()) })
    }
}
fn bridge(socket: Arc<Socket>) -> Arc<dyn nest_core::NativeWebSocketAdapter> {
    let events = Arc::downgrade(&socket);
    Arc::new(nest_core::CommonWebSocketAdapter::new(
        socket,
        7777,
        Some("/messages".to_string()),
        vec![WsMessageHandler {
            message: "chat".to_string(),
            callback: Arc::new(|_| Box::pin(async { Ok(Arc::new(()) as nest_common::Instance) })),
            isAckHandledManually: false,
        }],
        Arc::new(|v| Box::pin(futures_util::stream::iter([Ok(v)]))),
        Arc::new(|_| {}),
        Arc::new(move |e| {
            if let Some(socket) = events.upgrade() {
                socket.event(e)
            }
        }),
    ))
}
#[tokio::test]
async fn socket_readiness_binding_failures_and_shutdown() {
    let app = NestFactory::create(
        &Root::definition(),
        NestFactoryOptions::embedded(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let socket = Arc::new(Socket::default());
    App::useWebSocketAdapter(&app, bridge(socket.clone())).unwrap();
    let driver = Arc::new(Driver::default());
    assert!(App::getMicroservices(&app).is_empty());
    App::connectMicroservice(&app, "worker", driver.clone(), None).unwrap();
    assert_eq!(App::getMicroservices(&app).len(), 1);
    App::startAllMicroservices(&app).await.unwrap();
    App::init(&app).await.unwrap();
    assert_eq!(*driver.0.lock().unwrap(), ["start"]);
    let connect = socket.connect.lock().unwrap().take().unwrap();
    connect(Arc::new(2));
    connect(Arc::new(3));
    App::close(&app).await.unwrap();
    connect(Arc::new(4));
    assert_eq!(
        *socket.events.lock().unwrap(),
        [
            "create",
            "drop:1",
            "disconnect:2",
            "chat:2",
            "disconnect:3",
            "drop:3",
            "binding failed",
            "close",
            "drop:4"
        ]
    );
}

#[tokio::test]
async fn transport_lifecycle_events_and_global_registration() {
    let driver = Arc::new(Driver::default());
    let svc = NestFactory::createMicroservice(
        &Root::definition(),
        NestFactoryOptions::embedded(),
        driver.clone(),
    )
    .await
    .unwrap();
    let ctx = Micro::getApplicationContext(&svc);
    let events = Arc::new(Mutex::new(Vec::new()));
    let log = events.clone();
    Micro::on(
        &svc,
        "status",
        Arc::new(move |s| log.lock().unwrap().push(s.to_owned())),
    )
    .unwrap();
    assert!(Micro::on(&svc, "unknown", Arc::new(|_| {})).is_err());
    assert!(Arc::ptr_eq(
        &Micro::unwrapAs::<Driver>(&svc).unwrap(),
        &driver
    ));
    assert!(Micro::unwrapAs::<String>(&svc).is_err());
    let adapter = bridge(Default::default());
    Micro::useWebSocketAdapter(&svc, adapter.clone());
    Micro::useGlobalGuards(&svc, vec![Arc::new(|_| Box::pin(async { Ok(true) }))]).unwrap();
    Micro::useGlobalPipes(&svc, vec![Arc::new(|v, _| Box::pin(async move { Ok(v) }))]).unwrap();
    Micro::useGlobalFilters(
        &svc,
        vec![
            nest_common::contracts::external_filter::ExternalFilterMetadata {
                statuses: vec![],
                func: Arc::new(|_, _| Box::pin(async { Ok(None) })),
            },
        ],
    )
    .unwrap();
    Micro::useGlobalInterceptors(&svc, vec![Arc::new(|_, next| next())]).unwrap();
    Micro::registerPreRequestHook(&svc, vec![Arc::new(|_, _| Box::pin(async { Ok(()) }))]);
    let config = ctx.applicationConfig();
    assert!(config.getIoAdapter().is_some());
    assert_eq!(config.getGlobalGuards().len(), 1);
    assert_eq!(config.getGlobalPipes().len(), 1);
    assert_eq!(config.getGlobalFilters().len(), 1);
    assert_eq!(config.getGlobalInterceptors().len(), 1);
    assert_eq!(config.getGlobalPreRequestHooks().len(), 1);
    let transport = Micro::getTransportServer(&svc);
    ITransportServer::listen(transport.as_ref(), ctx.clone())
        .await
        .unwrap();
    ITransportServer::close(transport.as_ref()).await.unwrap();
    assert_eq!(*driver.0.lock().unwrap(), ["start", "stop"]);
    Micro::listen(&svc).await.unwrap();
    assert!(events.lock().unwrap().iter().any(|s| s == "running"));
    Micro::close(&svc).await.unwrap();
    assert_eq!(
        *driver.0.lock().unwrap(),
        ["start", "stop", "start", "stop"]
    );
}

#[tokio::test]
async fn adapter_delegates_verbs_and_dispatches_to_the_current_instance() {
    use nest_common::{HttpValue, Instance, interfaces::http::HttpHandler};
    let first = NestFactory::create(
        Root,
        NestFactoryOptions::embedded(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let second = NestFactory::create(
        Root,
        NestFactoryOptions::embedded(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let mut adapter = first.httpAdapter();
    assert!(std::ptr::eq(adapter.getInstance(), &first));
    adapter.setInstance(&second);
    assert!(std::ptr::eq(adapter.getInstance(), &second));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let captured = calls.clone();
    adapter.setOnRouteTriggered(Some(Arc::new(move |method, path| {
        captured
            .lock()
            .unwrap()
            .push((method.to_owned(), path.to_owned()))
    })));
    assert!(adapter.getOnRouteTriggered().is_some());
    let handler: HttpHandler = Arc::new(|req, _| {
        Box::pin(async move { Ok(Arc::new(HttpValue::String(req.method.clone())) as Instance) })
    });
    let mut paths = vec![];
    macro_rules! routes {
        ($($name:ident => $verb:literal),+) => {$({
            let path=concat!("/test-",$verb);
            adapter.$name(Some(path),handler.clone()).unwrap();
            paths.push(($verb,path));
        })+};
    }
    routes!(get=>"GET",post=>"POST",put=>"PUT",patch=>"PATCH",delete=>"DELETE",
        options=>"OPTIONS",head=>"HEAD",all=>"ALL",query=>"QUERY",search=>"SEARCH",
        propfind=>"PROPFIND",proppatch=>"PROPPATCH",mkcol=>"MKCOL",copy=>"COPY",r#move=>"MOVE",
        lock=>"LOCK",unlock=>"UNLOCK");
    adapter.get(None, handler).unwrap();
    paths.push(("GET", "/"));
    Server::init(&second).await.unwrap();
    for (verb, path) in &paths {
        let method = if *verb == "ALL" { "PATCH" } else { *verb };
        let response = second
            .dispatch(HttpRequest::new(method, *path))
            .await
            .unwrap();
        assert_eq!(
            response.status,
            Some(if method == "POST" { 201 } else { 200 }),
            "{method} {path}"
        );
        if method == "HEAD" {
            assert!(response.body.is_none());
        } else {
            assert_eq!(
                response.body.unwrap().downcast_ref::<HttpValue>(),
                Some(&HttpValue::String(method.into()))
            );
        }
    }
    assert_eq!(calls.lock().unwrap().len(), paths.len());
    adapter.setOnRouteTriggered(None);
    assert!(adapter.getOnRouteTriggered().is_none());
    second
        .dispatch(HttpRequest::new("PUT", "/test-ALL"))
        .await
        .unwrap();
    assert_eq!(
        calls.lock().unwrap().last().cloned(),
        Some(("ALL".into(), "/test-ALL".into()))
    );
    assert_eq!(calls.lock().unwrap().len(), paths.len() + 1);
    assert_eq!(
        first
            .dispatch(HttpRequest::new("GET", "/test-GET"))
            .await
            .unwrap()
            .status,
        Some(404)
    );
    Server::beforeClose(&second).await.unwrap();
    Server::close(&second).await.unwrap();
    App::close(&first).await.unwrap();
}

#[tokio::test]
async fn adapter_preserves_response_headers_cookie_scope_and_commit_rules() {
    use nest_common::{CookieSerializeOptions, HttpValue};
    use nest_core::helpers::cookies::cookie_signer::CookieSigner;
    let app = NestFactory::create(
        Root,
        NestFactoryOptions::embedded(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let adapter = app.httpAdapter();
    Server::initHttpServer(&app, &Default::default());
    assert_eq!(adapter.getType(), "hyper");
    assert_eq!(
        adapter.isRouteOrderSensitive(),
        app.getHttpAdapter().isRouteOrderSensitive()
    );
    let mut req = HttpRequest::new("PATCH", "/path");
    req.setHeader("Host", "example.org:8080");
    assert_eq!(
        adapter.getRequestHostname(&req).as_deref(),
        Some("example.org")
    );
    assert_eq!(adapter.getRequestMethod(&req), "PATCH");
    let response = ResponseRef::default();
    adapter.status(&response, 202).unwrap();
    adapter.setHeader(&response, "X-Test", "one").unwrap();
    adapter.appendHeader(&response, "x-TEST", "two").unwrap();
    assert_eq!(
        adapter.getHeader(&response, "x-test"),
        Some(HttpValue::Array(vec![
            HttpValue::from("one"),
            HttpValue::from("two")
        ]))
    );
    adapter.setHeader(&response, "x-test", "new").unwrap();
    assert_eq!(
        adapter.getHeader(&response, "X-TEST"),
        Some(HttpValue::from("new"))
    );
    let options = CookieSerializeOptions {
        signed: true,
        ..Default::default()
    };
    assert!(
        adapter
            .setCookie(&response, "theme", "dark", &options)
            .is_err()
    );
    let signer = Arc::new(CookieSigner::new("secret").unwrap());
    adapter.setCookieSigner(Some(signer.clone()));
    assert!(Arc::ptr_eq(
        &signer,
        &app.getConfig().getCookieSigner().unwrap()
    ));
    adapter
        .setCookie(&response, "theme", "dark", &options)
        .unwrap();
    adapter.clearCookie(&response, "theme", &options).unwrap();
    let HttpValue::Array(cookies) = adapter.getHeader(&response, "Set-Cookie").unwrap() else {
        panic!()
    };
    assert_eq!(cookies.len(), 2);
    assert!(matches!(&cookies[1],HttpValue::String(line) if line.contains("Max-Age=0")));
    assert!(!adapter.isHeadersSent(&response));
    adapter
        .reply(&response, Some(Arc::new(HttpValue::from("ok"))), None)
        .unwrap();
    assert!(adapter.isHeadersSent(&response));
    assert_eq!(response.lock().unwrap().status, Some(202));
    assert!(adapter.appendHeader(&response, "x-test", "late").is_err());
    let redirect = ResponseRef::default();
    redirect
        .lock()
        .unwrap()
        .headers
        .insert("Location".into(), vec!["stale".into()]);
    adapter.redirect(&redirect, 307, "/new").unwrap();
    assert_eq!(
        adapter.getHeader(&redirect, "location"),
        Some(HttpValue::from("/new"))
    );
    let err: HttpError = nest_common::BadRequestException::new("test").into();
    assert_eq!(adapter.mapException(err).status(), 400);
    App::close(&app).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn common_context_keeps_request_identity_and_strict_selection() {
    use nest_common::{GetOrResolveOptions, InjectionToken};
    use nest_core::ContextId;
    let ctx = NestFactory::createApplicationContext(Root, NestFactoryOptions::embedded())
        .await
        .unwrap();
    let root = InjectionToken::of::<Root>();
    let app = Context::get(&ctx, &root, None).unwrap().one().unwrap();
    let all = Context::get(
        &ctx,
        &root,
        Some(GetOrResolveOptions {
            strict: true,
            each: true,
        }),
    )
    .unwrap()
    .each();
    assert_eq!(all.len(), 1);
    assert!(Arc::ptr_eq(&app, &all[0]));
    let request = InjectionToken::named("REQUEST");
    let mut tasks = Vec::new();
    let ready = Arc::new(tokio::sync::Barrier::new(8));
    for id in 0..8u32 {
        let ready = ready.clone();
        let ctx = ctx.clone();
        let token = request.clone();
        tasks.push(tokio::spawn(async move {
            let context = ContextId::new();
            let data: nest_common::Instance = Arc::new(id);
            ready.wait().await;
            Context::registerRequestByContextId(&ctx, data.clone(), &context).unwrap();
            let retrieved = Context::resolve(&ctx, &token, Some(context), None)
                .await
                .unwrap()
                .one()
                .unwrap();
            assert!(Arc::ptr_eq(&data, &retrieved));
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    Context::close(&ctx, None).await.unwrap();
    assert!(Context::get(&ctx, &root, None).is_err());
    Context::close(&ctx, None).await.unwrap();
}

#[tokio::test]
async fn common_and_server_cors_install_real_origin_policy() {
    for path in ["app", "server", "factory"] {
        let mut options = NestFactoryOptions::embedded();
        if path == "factory" {
            options.cors = nest_common::CorsSetting::Enabled;
        }
        let app = NestFactory::create(
            Root,
            options,
            Arc::new(HyperHttpAdapter),
        )
        .await
        .unwrap();
        if path == "server" {
            Server::enableCors(&app, Default::default()).unwrap();
        } else if path == "app" {
            App::enableCors(&app, Default::default()).unwrap();
        }
        app.httpAdapter()
            .get(
                Some("/cors"),
                Arc::new(|_, _| {
                    Box::pin(async {
                        Ok(Arc::new(nest_common::HttpValue::from("ok")) as nest_common::Instance)
                    })
                }),
            )
            .unwrap();
        let mut req = HttpRequest::new("GET", "/cors");
        req.setHeader("Origin", "https://example.org");
        let res = app.dispatch(req).await.unwrap();
        assert_eq!(res.headers["access-control-allow-origin"], ["*"]);
        App::close(&app).await.unwrap();
    }
}

#[tokio::test]
async fn static_files_and_named_view_engine_follow_configured_directories() {
    let app = NestFactory::create(
        Root,
        NestFactoryOptions::embedded(),
        Arc::new(HyperHttpAdapter),
    )
    .await
    .unwrap();
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let tests = root.join("tests");
    app.useStaticAssets(&tests, Default::default()).unwrap();
    app.setBaseViewsDir(vec![root, tests.clone()]).unwrap();
    app.registerViewEngine("rs", Arc::new(|view, _| Box::pin(async move { Ok(view) })))
        .unwrap();
    app.setViewEngine(".rs").unwrap();
    let renderer = app.getConfig().getViewRenderer().unwrap();
    let output = renderer("common_interfaces".into(), Arc::new(()))
        .await
        .unwrap();
    assert_eq!(
        std::path::PathBuf::from(output),
        tests.join("common_interfaces.rs")
    );
    assert!(renderer("../outside".into(), Arc::new(())).await.is_err());
    assert!(app.setViewEngine("unregistered").is_err());
    let response = app
        .dispatch(HttpRequest::new("GET", "/common_interfaces.rs"))
        .await
        .unwrap();
    assert_eq!(response.status, Some(200));
    App::close(&app).await.unwrap();
}
