use crate::{
    adapters::{HttpRequest, MemoryHttpAdapter},
    application_config::{ApplicationConfig, RouteConflictPolicy},
    router::{
        interfaces::{
            resolved_route_interface::ResolvedRoute,
            route_resolution_options_interface::RouteResolutionOptions,
        },
        router_execution_context::HandlerMetadata,
        routes_resolver::RoutesResolver,
    },
};
use std::sync::{Arc, Barrier, Mutex};

#[tokio::test]
async fn not_found_uses_method_and_url_from_adapter() {
    use crate::{
        adapters::HttpValue, exceptions::base_exception_filter::HttpError,
        router::router_execution_context::RouterExecutionContext,
        unit_tests::support::noop_adapter::NoopHttpAdapter,
    };

    let resolver = RoutesResolver::new(
        Arc::new(ApplicationConfig::default()),
        Arc::new(NoopHttpAdapter),
    );
    let request = Arc::new(HttpRequest::new("GET", "/missing?tag=one%20two"));
    let response = RouterExecutionContext::emptyResponse();

    let error = resolver
        .invokeNotFound(request, response)
        .await
        .unwrap_err();
    assert!(error.typedCause::<nest_common::NotFoundException>().is_some());
    let HttpError::Exception {
        status: 404,
        response: HttpValue::Object(body),
        ..
    } = error.responseError()
    else {
        panic!("expected a structured not-found error");
    };
    assert_eq!(body["message"], HttpValue::String("Cannot  ".into()));
}

#[tokio::test]
async fn empty_controller_path_or_host_list_mounts_no_http_routes() {
    use crate::injector::instance_wrapper::InjectionToken;
    use crate::interfaces::module_definition_interface::NativeModule;
    use crate::{NestFactory, NestFactoryOptions};

    #[derive(Default)]
    struct NoPath;
    #[crate::Controller(path = [])]
    impl NoPath {
        #[Get]
        fn disabled(&self) -> String {
            "path".into()
        }
    }

    #[derive(Default)]
    struct NoHost;
    #[crate::Controller(path = "hostless", host = [])]
    impl NoHost {
        #[Get]
        fn disabled(&self) -> String {
            "host".into()
        }
    }

    #[derive(Default)]
    #[crate::Module(controllers = [NoPath, NoHost])]
    struct Root;

    let app = NestFactory::create(
        &Root::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    let context = app.getApplicationContext();
    let path_controller = context
        .get(&InjectionToken::of::<NoPath>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<NoPath>()
        .unwrap();
    let host_controller = context
        .get(&InjectionToken::of::<NoHost>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<NoHost>()
        .unwrap();
    assert_eq!(path_controller.disabled(), "path");
    assert_eq!(host_controller.disabled(), "host");
    for path in ["/", "/hostless"] {
        assert_eq!(
            app.dispatch(HttpRequest::new("GET", path))
                .await
                .unwrap()
                .status,
            Some(404),
            "{path}",
        );
    }
    app.close().await.unwrap();
}

#[tokio::test]
async fn route_mapping_logs_use_unversioned_paths_and_effective_versions() {
    use crate::application_config::{VersioningOptions, VersioningType};
    use crate::interfaces::module_definition_interface::NativeModule;
    use crate::{NestFactory, NestFactoryOptions};

    #[derive(Default)]
    struct Cats;
    #[crate::Controller(path = ["cats", "kittens"], version = ["1", "2"])]
    impl Cats {
        #[Get("list")]
        fn list(&self) -> String {
            "cats".into()
        }

        #[Get("health")]
        #[Version("3")]
        fn health(&self) -> String {
            "ok".into()
        }
    }

    #[derive(Default)]
    #[crate::Module(controllers = [Cats])]
    struct Root;

    let logs = Arc::new(Mutex::new(Vec::new()));
    let sink = logs.clone();
    let mut options = NestFactoryOptions::default();
    options.context.logger.sink = Some(Arc::new(move |message| {
        if message.starts_with("Cats {") || message.starts_with("Mapped {") {
            sink.lock().unwrap().push(message.to_owned());
        }
    }));
    let app = NestFactory::create(&Root::definition(), options, Arc::new(MemoryHttpAdapter))
        .await
        .unwrap();
    app.setGlobalPrefix("api");
    app.enableVersioning(VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: Vec::new(),
    });
    app.init().await.unwrap();
    app.init().await.unwrap();
    assert_eq!(
        *logs.lock().unwrap(),
        [
            "Cats {/api/cats} (version: 1,2):",
            "Mapped {/api/cats/list, GET} (version: 1,2) route",
            "Mapped {/api/cats/health, GET} (version: 3) route",
            "Cats {/api/kittens} (version: 1,2):",
            "Mapped {/api/kittens/list, GET} (version: 1,2) route",
            "Mapped {/api/kittens/health, GET} (version: 3) route",
        ]
    );
    assert_eq!(
        app.dispatch(HttpRequest::new("GET", "/api/v3/kittens/health"))
            .await
            .unwrap()
            .status,
        Some(200)
    );
    app.close().await.unwrap();
}

fn route(path: &str) -> ResolvedRoute {
    ResolvedRoute::new(
        "GET",
        path,
        HandlerMetadata::new(
            "handler",
            Arc::new(|_, _, _, _| {
                Box::pin(async {
                    Ok(Arc::new("ok".to_owned()) as crate::injector::instance_wrapper::Instance)
                })
            }),
        ),
    )
    .unwrap()
}
#[test]
fn observe_routes_without_registration_then_register() {
    let r = RoutesResolver::new(
        Arc::new(ApplicationConfig::default()),
        Arc::new(MemoryHttpAdapter),
    );
    let observed = Arc::new(Mutex::new(vec![]));
    let o = observed.clone();
    r.resolveWithOptions(
        vec![route("/a"), route("/b")],
        RouteResolutionOptions {
            onRouteResolved: Some(Arc::new(move |r| o.lock().unwrap().push(r.path.clone()))),
            deferRegistration: true,
        },
    )
    .unwrap();
    assert_eq!(*observed.lock().unwrap(), ["/a", "/b"]);
    assert!(r.getRoutes().is_empty());
    r.registerResolvedRoute(route("/a")).unwrap();
    let mut request = HttpRequest::new("GET", "/a");
    assert!(r.resolveRoute(&mut request).unwrap().is_some());
}
#[test]
fn concurrent_route_registration_preserves_every_route() {
    let config = Arc::new(ApplicationConfig::default());
    let r = Arc::new(RoutesResolver::new(config, Arc::new(MemoryHttpAdapter)));
    let gate = Arc::new(Barrier::new(8));
    std::thread::scope(|scope| {
        for i in 0..8 {
            let r = r.clone();
            let gate = gate.clone();
            scope.spawn(move || {
                gate.wait();
                r.registerResolvedRoute(route(&format!("/route-{i}")))
                    .unwrap();
            });
        }
    });
    assert_eq!(r.getRoutes().len(), 8);
    for i in 0..8 {
        let mut req = HttpRequest::new("GET", format!("/route-{i}"));
        assert!(r.resolveRoute(&mut req).unwrap().is_some());
    }
}
#[test]
fn conflict_failure_preserves_old_registry() {
    let config = Arc::new(ApplicationConfig::default());
    config.setRouteConflictPolicy(Some(RouteConflictPolicy::Error));
    let r = RoutesResolver::new(config, Arc::new(MemoryHttpAdapter));
    r.registerResolvedRoute(route("/a")).unwrap();
    assert!(r.registerResolvedRoute(route("/a")).is_err());
    assert_eq!(r.getRoutes().len(), 1);
}

#[test]
fn custom_version_prefers_extractor_order_and_falls_back_to_neutral() {
    use crate::application_config::{VersioningOptions, VersioningType};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let config = Arc::new(ApplicationConfig::default());
    config.enableVersioning(VersioningOptions {
        strategy: VersioningType::custom(move |request| {
            count.fetch_add(1, Ordering::SeqCst);
            request
                .header("x-versions")
                .into_iter()
                .flat_map(|s| s.split(','))
                .map(str::to_owned)
                .collect()
        }),
        defaultVersion: vec![],
    });
    let resolver = RoutesResolver::new(config, Arc::new(MemoryHttpAdapter));
    let mut low = route("/versions");
    low.version = Some(vec![Some("1".into())]);
    let mut high = route("/versions");
    high.version = Some(vec![Some("2".into())]);
    let mut neutral = route("/versions");
    neutral.version = Some(vec![None]);
    resolver.resolve(vec![neutral, low, high]).unwrap();
    let mut req = HttpRequest::new("GET", "/versions");
    req.setHeader("x-versions", "3,2,1,2");
    assert_eq!(
        resolver.resolveRoute(&mut req).unwrap().unwrap().version,
        Some(vec![Some("2".into())])
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    req.setHeader("x-versions", "1,2");
    assert_eq!(
        resolver.resolveRoute(&mut req).unwrap().unwrap().version,
        Some(vec![Some("1".into())])
    );
    req.setHeader("x-versions", "9");
    assert_eq!(
        resolver.resolveRoute(&mut req).unwrap().unwrap().version,
        Some(vec![None])
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[test]
fn host_routing_rejects_duplicate_authorities_and_accepts_mixed_case_names() {
    let r = RoutesResolver::new(
        Arc::new(ApplicationConfig::default()),
        Arc::new(MemoryHttpAdapter),
    );
    let mut x = route("/tenant");
    x.host = Some(":tenant.example.test".into());
    r.resolve(vec![x]).unwrap();
    let mut req = HttpRequest::new("GET", "/tenant");
    req.headers
        .insert("Host".into(), vec!["ACME.example.test:80".into()]);
    assert!(r.resolveRoute(&mut req).unwrap().is_some());
    assert_eq!(
        req.hosts["tenant"],
        crate::adapters::HttpValue::from("ACME")
    );
    req.headers
        .insert("host".into(), vec!["other.example.test".into()]);
    assert!(r.resolveRoute(&mut req).unwrap().is_none());
    req.setHeader("Host", "ACME.example.test");
    req.setHeader(":authority", "other.example.test");
    assert!(r.resolveRoute(&mut req).unwrap().is_none());
    req.headers.remove("host");
    assert!(r.resolveRoute(&mut req).unwrap().is_some());
}
#[test]
fn route_replacement_drops_old_user_handler_after_registry_unlock() {
    struct Reentrant {
        resolver: std::sync::Weak<RoutesResolver>,
        count: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Drop for Reentrant {
        fn drop(&mut self) {
            if let Some(r) = self.resolver.upgrade() {
                assert!(r.getRoutes().is_empty());
            }
            self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let r = Arc::new(RoutesResolver::new(
        Arc::new(ApplicationConfig::default()),
        Arc::new(MemoryHttpAdapter),
    ));
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let guard = Reentrant {
        resolver: Arc::downgrade(&r),
        count: count.clone(),
    };
    let meta = HandlerMetadata::new(
        "reentrant",
        Arc::new(move |_, _, _, _| {
            let _ = &guard;
            Box::pin(async { Ok(Arc::new(0u8) as crate::injector::instance_wrapper::Instance) })
        }),
    );
    r.resolve(vec![ResolvedRoute::new("GET", "/old", meta).unwrap()])
        .unwrap();
    r.resolve(vec![]).unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn controller_host_list_publishes_one_route_and_dispatches_each_alias() {
    use crate::interfaces::module_definition_interface::NativeModule;
    use crate::{NestFactory, NestFactoryOptions};
    #[derive(Default)]
    struct Sites;
    #[crate::Controller(path="sites",host=["a.example","b.example","a.example"])]
    impl Sites {
        #[Get]
        fn list(&self) -> String {
            "OK".into()
        }
    }
    #[derive(Default)]
    #[crate::Module(controllers=[Sites])]
    struct Root;
    let app = NestFactory::create(
        &Root::definition(),
        NestFactoryOptions::default(),
        Arc::new(MemoryHttpAdapter),
    )
    .await
    .unwrap();
    for (host, status) in [
        ("a.example", 200),
        ("B.example", 200),
        ("other.example", 404),
    ] {
        let mut req = HttpRequest::new("GET", "/sites");
        req.setHeader("host", host);
        assert_eq!(
            app.dispatch(req).await.unwrap().status,
            Some(status),
            "{host}"
        );
    }
    let routes = app.getRoutes();
    assert_eq!(routes.len(), 1);
    assert_eq!(
        routes[0].hosts().collect::<Vec<_>>(),
        ["a.example", "b.example"]
    );
    app.close().await.unwrap();
}
