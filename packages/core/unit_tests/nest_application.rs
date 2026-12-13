use crate::{
    NestApplication, NestFactory, NestFactoryOptions,
    adapters::{AbstractHttpAdapter, HttpRequest, HttpValue, MemoryHttpAdapter},
    application_config::{
        RouteConflictPolicy, RouteResolutionStrategy, VersioningOptions, VersioningType,
    },
    guards::guards_consumer::Guard,
    injector::instance_wrapper::{InjectionToken, Instance},
    interceptors::interceptors_consumer::NestInterceptor,
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata},
    middleware::{
        builder::{Middleware, MiddlewareBuilder},
        routes_mapper::RouteInfo,
    },
    pipes::{params_token_factory::RouteParamtypes, pipes_consumer::PipeTransform},
    router::{
        interfaces::{
            exceptions_filter_interface::ExceptionFilterMetadata,
            resolved_route_interface::ResolvedRoute,
        },
        router_execution_context::{HandlerMetadata, ParamProperties},
        router_response_controller::CustomHeader,
    },
    unit_tests::support::executor::block_on,
};
use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicUsize, Ordering},
};
#[derive(Default)]
struct Root;
fn app() -> NestApplication {
    block_on(NestFactory::create(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap()
}
fn route(method: &str, path: &str, value: &str) -> ResolvedRoute {
    let value = value.to_owned();
    ResolvedRoute::new(
        method,
        path,
        HandlerMetadata::new(
            "hello",
            Arc::new(move |_, _, _, _| {
                let v = value.clone();
                Box::pin(async move { Ok(Arc::new(HttpValue::String(v)) as Instance) })
            }),
        ),
    )
    .unwrap()
}
fn val(r: &crate::adapters::HttpResponse) -> HttpValue {
    (*r.body.clone().unwrap().downcast::<HttpValue>().unwrap()).clone()
}
#[test]
fn pipeline_order_status_and_params() {
    let app = app();
    let log = Arc::new(Mutex::new(vec![]));
    let m: Middleware = {
        let l = log.clone();
        Arc::new(move |_, _, next| {
            let l = l.clone();
            Box::pin(async move {
                l.lock().unwrap().push("middleware-before");
                next().await?;
                l.lock().unwrap().push("middleware-after");
                Ok(())
            })
        })
    };
    let mut builder = MiddlewareBuilder::default();
    builder
        .apply(vec![m])
        .forRoutes(vec![RouteInfo::new("/users", None)])
        .unwrap();
    app.registerMiddleware("root", builder.build());
    let g: Guard = {
        let l = log.clone();
        Arc::new(move |_| {
            let l = l.clone();
            Box::pin(async move {
                l.lock().unwrap().push("guard");
                Ok(true)
            })
        })
    };
    let i: NestInterceptor = {
        let l = log.clone();
        Arc::new(move |_, next| {
            let l = l.clone();
            Box::pin(async move {
                l.lock().unwrap().push("interceptor-before");
                let r = next().await?;
                l.lock().unwrap().push("interceptor-after");
                Ok(r)
            })
        })
    };
    let p: PipeTransform = {
        let l = log.clone();
        Arc::new(move |value, _| {
            let l = l.clone();
            Box::pin(async move {
                l.lock().unwrap().push("pipe");
                let HttpValue::String(v) = &*value.downcast::<HttpValue>().unwrap() else {
                    panic!("string")
                };
                Ok(Arc::new(HttpValue::String(v.to_uppercase())) as Instance)
            })
        })
    };
    let mut metadata = HandlerMetadata::new("handle", {
        let l = log.clone();
        Arc::new(move |_, _, _, params| {
            let l = l.clone();
            Box::pin(async move {
                l.lock().unwrap().push("handler");
                Ok(params[0].clone())
            })
        })
    });
    metadata.params.push(ParamProperties {
        index: 0,
        kind: RouteParamtypes::Param,
        data: Some("id".into()),
        metatype: None,
        schema: None,
        pipes: vec![],
    });
    metadata.headers.push(CustomHeader {
        name: "x-handler".into(),
        value: Arc::new(|| "ok".into()),
    });
    app.useGlobalGuards(vec![g]);
    app.useGlobalPipes(vec![p]);
    app.useGlobalInterceptors(vec![i]);
    app.registerRouter(vec![
        ResolvedRoute::new("POST", "/users/:id", metadata).unwrap(),
    ])
    .unwrap();
    let response = block_on(app.dispatch(HttpRequest::new("POST", "/users/bob"))).unwrap();
    assert_eq!(response.status, Some(201));
    assert_eq!(val(&response), HttpValue::from("BOB"));
    assert_eq!(response.headers["x-handler"], vec!["ok"]);
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            "middleware-before",
            "guard",
            "interceptor-before",
            "pipe",
            "handler",
            "interceptor-after",
            "middleware-after"
        ]
    );
}
#[test]
fn guard_denial_404_filter_and_route_order() {
    let app = app();
    app.getConfig()
        .setRouteResolutionStrategy(Some(RouteResolutionStrategy::Specificity));
    app.getConfig()
        .setRouteConflictPolicy(Some(RouteConflictPolicy::Error));
    let mut denied = HandlerMetadata::new(
        "denied",
        Arc::new(|_, _, _, _| Box::pin(async { panic!("denied handler executed") })),
    );
    denied
        .guards
        .push(Arc::new(|_| Box::pin(async { Ok(false) })));
    let mut denied = ResolvedRoute::new("GET", "/private", denied).unwrap();
    let adapter = app.getHttpAdapter();
    denied.filters.push(ExceptionFilterMetadata {
        statuses: vec![403],
        func: Arc::new(move |_, _, res| {
            let adapter = adapter.clone();
            Box::pin(async move {
                adapter.reply(&res, Some(Arc::new(HttpValue::from("blocked"))), Some(403))?;
                Ok(true)
            })
        }),
    });
    app.registerRouter(vec![
        route("GET", "/users/:id", "generic"),
        route("GET", "/users/me", "specific"),
        denied,
    ])
    .unwrap();
    let res = block_on(app.dispatch(HttpRequest::new("GET", "/users/me"))).unwrap();
    assert_eq!(val(&res), HttpValue::from("specific"));
    let res = block_on(app.dispatch(HttpRequest::new("GET", "/private"))).unwrap();
    assert_eq!(res.status, Some(403));
    assert_eq!(val(&res), HttpValue::from("blocked"));
    let res = block_on(app.dispatch(HttpRequest::new("GET", "/missing"))).unwrap();
    assert_eq!(res.status, Some(404));
    let res = block_on(app.dispatch(HttpRequest::new("HEAD", "/users/me"))).unwrap();
    assert_eq!(res.status, Some(200));
    assert!(res.body.is_none());
    app.getConfig()
        .setRouteConflictPolicy(Some(RouteConflictPolicy::Error));
    assert!(
        app.registerRouter(vec![
            route("GET", "/a/:id", "a"),
            route("GET", "/a/:name", "b")
        ])
        .is_err()
    );
    assert_eq!(
        val(&block_on(app.dispatch(HttpRequest::new("GET", "/users/me"))).unwrap()),
        HttpValue::from("specific")
    );
}
#[test]
fn concurrent_request_di_contexts_and_release() {
    let app = app();
    let ctx = app.getApplicationContext().clone();
    let barrier = Arc::new(Barrier::new(8));
    let calls = Arc::new(AtomicUsize::new(0));
    let request_refs = Arc::new(Mutex::new(Vec::new()));
    let refs = request_refs.clone();
    let metadata = HandlerMetadata::new(
        "req",
        Arc::new(move |req, _, context, _| {
            let ctx = ctx.clone();
            let barrier = barrier.clone();
            let calls = calls.clone();
            let refs = refs.clone();
            Box::pin(async move {
                let instance = ctx
                    .resolve(
                        &InjectionToken::named("REQUEST"),
                        Some(context.clone()),
                        None,
                    )
                    .await?
                    .one()?
                    .downcast::<HttpRequest>()
                    .map_err(|_| "invalid request type")?;
                assert!(Arc::ptr_eq(&req, &instance));
                refs.lock().unwrap().push(Arc::downgrade(&req));
                calls.fetch_add(1, Ordering::SeqCst);
                barrier.wait();
                Ok(Arc::new(req.params["id"].clone()) as Instance)
            })
        }),
    );
    app.registerRouter(vec![
        ResolvedRoute::new("GET", "/req/:id", metadata).unwrap(),
    ])
    .unwrap();
    std::thread::scope(|scope| {
        for i in 0..8 {
            let app = app.clone();
            scope.spawn(move || {
                let r =
                    block_on(app.dispatch(HttpRequest::new("GET", format!("/req/{i}")))).unwrap();
                assert_eq!(val(&r), HttpValue::String(i.to_string()));
            });
        }
    });
    assert_eq!(request_refs.lock().unwrap().len(), 8);
    assert!(
        request_refs
            .lock()
            .unwrap()
            .iter()
            .all(|w| w.upgrade().is_none()),
        "request cache leaked"
    );
}
#[test]
fn middleware_short_circuit_and_header_versions() {
    let app = app();
    app.getConfig().enableVersioning(VersioningOptions {
        strategy: VersioningType::Header("x-version".into()),
        defaultVersion: vec![],
    });
    app.getConfig()
        .setRouteConflictPolicy(Some(RouteConflictPolicy::Error));
    let mut a = route("GET", "/hello", "one");
    a.version = Some(vec![Some("1".into())]);
    let mut b = route("GET", "/hello", "two");
    b.version = Some(vec![Some("2".into())]);
    app.registerRouter(vec![a, b]).unwrap();
    let mut req = HttpRequest::new("GET", "/hello");
    req.setHeader("X-Version", "2");
    assert_eq!(
        val(&block_on(app.dispatch(req)).unwrap()),
        HttpValue::from("two")
    );
    let mut builder = MiddlewareBuilder::default();
    let mw: Middleware = Arc::new(|_, res, _| {
        Box::pin(async move {
            MemoryHttpAdapter
                .reply(&res, Some(Arc::new(HttpValue::from("early"))), Some(202))
                .map_err(crate::exceptions::base_exception_filter::HttpError::Unknown)
        })
    });
    builder
        .apply(vec![mw])
        .forRoutes(vec![RouteInfo::new("/early", None)])
        .unwrap();
    app.registerMiddleware("early", builder.build());
    let res = block_on(app.dispatch(HttpRequest::new("GET", "/early"))).unwrap();
    assert_eq!(res.status, Some(202));
    assert_eq!(val(&res), HttpValue::from("early"));
}

#[test]
fn redirect_validation_and_concurrent_publication_are_atomic() {
    use crate::adapters::{AbstractHttpAdapter, MemoryHttpAdapter};
    use crate::router::router_execution_context::RouterExecutionContext;
    let response = RouterExecutionContext::emptyResponse();
    assert!(
        MemoryHttpAdapter
            .redirect(&response, 99, "/invalid")
            .is_err()
    );
    assert!(!response.lock().unwrap().headers.contains_key("location"));
    std::thread::scope(|scope| {
        let a = scope.spawn(|| MemoryHttpAdapter.redirect(&response, 302, "/first"));
        let b = scope.spawn(|| MemoryHttpAdapter.redirect(&response, 307, "/second"));
        let one = a.join().unwrap().is_ok();
        let two = b.join().unwrap().is_ok();
        assert_ne!(one, two);
        let r = response.lock().unwrap();
        assert_eq!(r.status, Some(if one { 302 } else { 307 }));
        assert_eq!(
            r.headers["location"][0],
            if one { "/first" } else { "/second" }
        );
    });
}

#[test]
fn preinitialized_context_still_initializes_http_adapter_once() {
    use crate::application_config::{
        ExcludeRouteMetadata, GlobalPrefixOptions, VersioningOptions, VersioningType,
    };
    use crate::exceptions::base_exception_filter::HttpError;
    use crate::interfaces::module_definition_interface::NativeModule;
    use crate::router::router_execution_context::RouterExecutionContext;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Health;
    #[crate::Controller(path = "health", version = "2")]
    impl Health {
        #[Get]
        fn check(&self) -> String {
            "healthy".into()
        }
    }
    #[derive(Default)]
    #[crate::Module(controllers = [Health])]
    struct WithHealth;
    let context = block_on(NestFactory::createApplicationContext(
        &WithHealth::definition(),
        Default::default(),
    ))
    .unwrap();
    struct CountAdapter {
        count: Arc<AtomicUsize>,
        hooks: Arc<Mutex<Vec<crate::HttpRouterHooks>>>,
    }
    impl AbstractHttpAdapter for CountAdapter {
        fn init(&self) -> crate::adapters::http_adapter::StreamFuture {
            self.count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
        fn registerResolvedRoutesWithHooks(
            &self,
            _: &[ResolvedRoute],
            hooks: &crate::HttpRouterHooks,
        ) -> Result<(), String> {
            self.hooks.lock().unwrap().push(hooks.clone());
            Ok(())
        }
        fn mapException(&self, error: HttpError) -> HttpError {
            match error {
                HttpError::Unknown(_) => HttpError::new(422, "mapped"),
                other => other,
            }
        }
        fn stream(
            &self,
            r: crate::adapters::ResponseRef,
            b: crate::router::streaming_body::Readable,
            s: Option<u16>,
        ) -> crate::adapters::http_adapter::StreamFuture {
            MemoryHttpAdapter.stream(r, b, s)
        }
        fn reply(
            &self,
            r: &crate::adapters::ResponseRef,
            b: Option<Instance>,
            s: Option<u16>,
        ) -> Result<(), String> {
            MemoryHttpAdapter.reply(r, b, s)
        }
        fn status(&self, r: &crate::adapters::ResponseRef, s: u16) -> Result<(), String> {
            MemoryHttpAdapter.status(r, s)
        }
        fn end(&self, r: &crate::adapters::ResponseRef) -> Result<(), String> {
            MemoryHttpAdapter.end(r)
        }
        fn redirect(
            &self,
            r: &crate::adapters::ResponseRef,
            s: u16,
            u: &str,
        ) -> Result<(), String> {
            MemoryHttpAdapter.redirect(r, s, u)
        }
        fn setHeader(
            &self,
            r: &crate::adapters::ResponseRef,
            n: &str,
            v: &str,
        ) -> Result<(), String> {
            MemoryHttpAdapter.setHeader(r, n, v)
        }
        fn appendHeader(
            &self,
            r: &crate::adapters::ResponseRef,
            n: &str,
            v: &str,
        ) -> Result<(), String> {
            MemoryHttpAdapter.appendHeader(r, n, v)
        }
        fn isHeadersSent(&self, r: &crate::adapters::ResponseRef) -> bool {
            MemoryHttpAdapter.isHeadersSent(r)
        }
    }
    let count = Arc::new(AtomicUsize::new(0));
    let hooks = Arc::new(Mutex::new(Vec::new()));
    let app = NestApplication::new(
        context,
        Arc::new(CountAdapter {
            count: count.clone(),
            hooks: hooks.clone(),
        }),
    );
    app.setGlobalPrefix("api");
    app.getConfig().setGlobalPrefixOptions(GlobalPrefixOptions {
        exclude: vec![ExcludeRouteMetadata {
            path: "health".into(),
            method: Some("GET".into()),
        }],
    });
    app.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: vec![],
    });
    app.registerRouter(vec![route("GET", "/", "ready")])
        .unwrap();
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                assert_eq!(
                    val(&block_on(app.dispatch(HttpRequest::new("GET", "/"))).unwrap()),
                    HttpValue::from("ready")
                )
            });
        }
    });
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let registered = {
        let hooks = hooks.lock().unwrap();
        assert_eq!(hooks.len(), 1);
        hooks[0].clone()
    };
    assert_eq!(registered.globalPrefix, "api");
    assert_eq!(
        registered.excludedRoutes,
        [crate::middleware::RouteInfo::new("/v2/health", Some("GET"))],
    );
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/v2/health")))
            .unwrap()
            .status,
        Some(200),
    );
    let request = Arc::new(HttpRequest::new("GET", "/unknown"));
    let response = RouterExecutionContext::emptyResponse();
    block_on((registered.notFound)(request.clone(), response.clone())).unwrap();
    assert_eq!(response.lock().unwrap().status, Some(404));
    assert_eq!(
        val(&response.lock().unwrap()).property("message"),
        Some(HttpValue::from("Cannot GET /unknown")),
    );
    let response = RouterExecutionContext::emptyResponse();
    block_on((registered.onError)(
        HttpError::Unknown("parse failed".into()),
        request.clone(),
        response.clone(),
    ))
    .unwrap();
    assert_eq!(response.lock().unwrap().status, Some(422));

    app.getConfig().setGlobalPrefixOptions(Default::default());
    block_on(app.refreshRoutes()).unwrap();
    assert!(hooks.lock().unwrap()[1].excludedRoutes.is_empty());
    block_on(app.close()).unwrap();
    assert!(block_on(app.init()).is_err());
    drop(app);
    assert!(block_on((registered.notFound)(request, response)).is_err());
}
#[test]
fn native_headers_and_head_error_path_use_same_http_contract() {
    let app = app();
    app.registerRouter(vec![route("GET", "/:id", "ok")])
        .unwrap();
    let res = block_on(app.dispatch(HttpRequest::new("HEAD", "/%ZZ"))).unwrap();
    assert_eq!(res.status, Some(400));
    assert!(res.body.is_none());
    let mut request = HttpRequest::new("GET", "/");
    request.headers.insert("X-Value".into(), vec!["one".into()]);
    request.headers.insert("x-value".into(), vec!["two".into()]);
    assert_eq!(request.headerValues("X-VALUE").count(), 2);
    request.setHeader("X-Value", "three");
    assert_eq!(
        request.headerValues("x-value").collect::<Vec<_>>(),
        ["three"]
    );
}
#[test]
fn panic_in_user_enhancers_and_handlers_returns_redacted_http_error() {
    for phase in [
        "guard",
        "interceptor",
        "pipe",
        "handler",
        "middleware",
        "filter",
    ] {
        let app = app();
        let mut metadata = HandlerMetadata::new(
            "panic-test",
            Arc::new(move |_, _, _, _| {
                Box::pin(async move {
                    if phase == "handler" || phase == "filter" {
                        panic!("private application details")
                    }
                    Ok(Arc::new(HttpValue::from("ok")) as Instance)
                })
            }),
        );
        if phase == "guard" {
            app.useGlobalGuards(vec![Arc::new(|_| panic!("private guard details"))]);
        }
        if phase == "interceptor" {
            app.useGlobalInterceptors(vec![Arc::new(|_, _| {
                Box::pin(async { panic!("private interceptor details") })
            })]);
        }
        if phase == "pipe" {
            metadata.params.push(ParamProperties {
                index: 0,
                kind: RouteParamtypes::Param,
                data: Some("id".into()),
                metatype: None,
                schema: None,
                pipes: vec![],
            });
            app.useGlobalPipes(vec![Arc::new(|_, _| panic!("private pipe details"))]);
        }
        if phase == "middleware" {
            let mut b = MiddlewareBuilder::default();
            let failing: Middleware = Arc::new(|_, _, _| {
                Box::pin(async { panic!("private middleware details") })
            });
            b.apply(vec![failing])
            .forRoutes(vec![RouteInfo::new("/panic", None)])
            .unwrap();
            app.registerMiddleware("root", b.build());
        }
        if phase == "filter" {
            app.useGlobalFilters(vec![ExceptionFilterMetadata {
                statuses: vec![],
                func: Arc::new(|_, _, _| panic!("private filter details")),
            }]);
        }
        app.registerRouter(vec![
            ResolvedRoute::new("GET", "/panic/:id", metadata).unwrap(),
        ])
        .unwrap();
        let response = block_on(app.dispatch(HttpRequest::new("GET", "/panic/1"))).unwrap();
        assert_eq!(response.status, Some(500), "{phase}");
        assert_eq!(
            val(&response).property("message"),
            Some(HttpValue::from("Internal server error")),
            "{phase}"
        );
    }
}
#[test]
fn preview_dispatch_never_runs_manual_handlers() {
    let mut options = NestFactoryOptions::default();
    options.context.preview = true;
    let app = block_on(NestFactory::create(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        options,
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    app.registerRouter(vec![route("GET", "/", "not allowed")])
        .unwrap();
    assert!(block_on(app.dispatch(HttpRequest::new("GET", "/"))).is_err());
}
