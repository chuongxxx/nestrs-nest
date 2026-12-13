//! Native contracts corresponding to ApplicationConfig upstream cases.
use crate::{
    application_config::{
        ApplicationConfig, ExcludeRouteMetadata, GlobalPrefixOptions, RouteConflictPolicy,
        RouteResolutionStrategy, VersioningOptions, VersioningType,
    },
    injector::instance_wrapper::{
        InjectionToken, Instance, InstanceWrapper, InstanceWrapperMetadata, Scope,
    },
};
use std::sync::Arc;

#[test]
fn global_prefix_default_and_update() {
    let config = ApplicationConfig::default();
    assert_eq!(config.getGlobalPrefix(), "");
    config.setGlobalPrefix("test");
    assert_eq!(config.getGlobalPrefix(), "test");
}
#[test]
fn global_prefix_options_default_and_update() {
    let config = ApplicationConfig::default();
    assert_eq!(
        config.getGlobalPrefixOptions(),
        GlobalPrefixOptions::default()
    );
    let options = GlobalPrefixOptions {
        exclude: vec![ExcludeRouteMetadata {
            path: "/health".into(),
            method: Some("GET".into()),
        }],
    };
    config.setGlobalPrefixOptions(options.clone());
    assert_eq!(config.getGlobalPrefixOptions(), options);
}
#[test]
fn adapter_constructor_setter_and_identity() {
    let config = ApplicationConfig::default();
    assert!(config.getIoAdapter().is_none());
    let adapter: Instance = Arc::new("adapter");
    let other: Instance = Arc::new("other");
    let with_adapter = ApplicationConfig::new(Some(adapter.clone()));
    assert!(Arc::ptr_eq(&with_adapter.getIoAdapter().unwrap(), &adapter));
    config.setIoAdapter(adapter.clone());
    assert!(Arc::ptr_eq(&config.getIoAdapter().unwrap(), &adapter));
    config.setIoAdapter(other.clone());
    assert!(Arc::ptr_eq(&config.getIoAdapter().unwrap(), &other));
}

fn request_wrapper() -> Arc<InstanceWrapper> {
    let mut metadata = InstanceWrapperMetadata::new(InjectionToken::named("request"), "request");
    metadata.scope = Scope::REQUEST;
    InstanceWrapper::new(metadata)
}
fn assert_instances(actual: &[Instance], expected: &[Instance]) {
    assert_eq!(actual.len(), expected.len());
    for (a, b) in actual.iter().zip(expected) {
        assert!(Arc::ptr_eq(a, b));
    }
}
// Rust's type-erased registry stores the actual callable trait object inside
// Instance. Use real enhancer values, not JS-style string mocks.
macro_rules! registry_contract {
    ($test:ident, $bulk:ident, $add:ident, $get:ident, $add_req:ident, $get_req:ident, $value:expr) => {
        fn $test() {
            let config = ApplicationConfig::default();
            let first: Instance = Arc::new($value);
            let second: Instance = Arc::new($value);
            let third: Instance = Arc::new($value);
            assert!(config.$get().is_empty());
            config.$bulk(vec![first.clone(), second.clone()]).unwrap();
            assert_instances(&config.$get(), &[first.clone(), second.clone()]);
            config.$add(third.clone());
            assert_instances(&config.$get(), &[first, second, third]);
            let request = request_wrapper();
            assert!(config.$get_req().is_empty());
            config.$add_req(request.clone());
            assert_eq!(config.$get_req().len(), 1);
            assert!(Arc::ptr_eq(&config.$get_req()[0], &request));
            assert_eq!(config.$get().len(), 3);
        }
    };
}
fn pipe() -> crate::pipes::pipes_consumer::PipeTransform {
    Arc::new(|value, _| Box::pin(async move { Ok(value) }))
}
fn guard() -> crate::guards::guards_consumer::Guard {
    Arc::new(|_| Box::pin(async { Ok(true) }))
}
fn interceptor() -> crate::interceptors::interceptors_consumer::NestInterceptor {
    Arc::new(|_, next| next())
}
// An ExceptionFilterMetadata is the native filter descriptor used by Core.
fn filter() -> crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata {
    crate::router::interfaces::exceptions_filter_interface::ExceptionFilterMetadata {
        statuses: vec![],
        func: Arc::new(|_, _, _| Box::pin(async { Ok(true) })),
    }
}
registry_contract!(
    global_pipe_registry_contract,
    useGlobalPipes,
    addGlobalPipe,
    getGlobalPipes,
    addGlobalRequestPipe,
    getGlobalRequestPipes,
    pipe()
);
#[test]
fn global_pipe_registry() {
    global_pipe_registry_contract();
}
registry_contract!(
    global_filter_registry_contract,
    useGlobalFilters,
    addGlobalFilter,
    getGlobalFilters,
    addGlobalRequestFilter,
    getGlobalRequestFilters,
    filter()
);
#[test]
fn global_filter_registry() {
    global_filter_registry_contract();
}
registry_contract!(
    global_guard_registry_contract,
    useGlobalGuards,
    addGlobalGuard,
    getGlobalGuards,
    addGlobalRequestGuard,
    getGlobalRequestGuards,
    guard()
);
#[test]
fn global_guard_registry() {
    global_guard_registry_contract();
}
registry_contract!(
    global_interceptor_registry_contract,
    useGlobalInterceptors,
    addGlobalInterceptor,
    getGlobalInterceptors,
    addGlobalRequestInterceptor,
    getGlobalRequestInterceptors,
    interceptor()
);
#[test]
fn global_interceptor_registry() {
    global_interceptor_registry_contract();
}

#[test]
fn pre_request_hooks_accumulate_in_order() {
    let config = ApplicationConfig::default();
    // ApplicationConfig stores type-erased native hook values without invoking them.
    let a: Instance = Arc::new(1u8);
    let b: Instance = Arc::new(2u8);
    let c: Instance = Arc::new(3u8);
    config.registerPreRequestHook(vec![a.clone(), b.clone()]);
    assert_instances(&config.getGlobalPreRequestHooks(), &[a.clone(), b.clone()]);
    config.registerPreRequestHook(vec![c.clone()]);
    assert_instances(&config.getGlobalPreRequestHooks(), &[a, b, c]);
}
fn versions(values: &[&str]) -> VersioningOptions {
    VersioningOptions {
        strategy: VersioningType::Uri,
        defaultVersion: values.iter().map(|v| v.to_string()).collect(),
    }
}
#[test]
fn versioning_default_set_single_and_deduplicate() {
    let config = ApplicationConfig::default();
    assert!(config.getVersioningOptions().is_none());
    let options = versions(&["1"]);
    config.enableVersioning(options.clone());
    assert_eq!(config.getVersioningOptions(), Some(options));
    config.enableVersioning(versions(&["1", "2", "2", "1"]));
    assert_eq!(config.getVersioningOptions(), Some(versions(&["1", "2"])));
}
#[test]
fn versioning_retains_caller_owned_configuration() {
    let config = ApplicationConfig::default();
    let options = versions(&["1", "1", "2"]);
    let snapshot = options.clone();
    config.enableVersioning(options.clone());
    assert_eq!(options, snapshot);
    assert_eq!(config.getVersioningOptions(), Some(versions(&["1", "2"])));
}
#[test]
fn route_conflict_policy_default_store_clear() {
    let config = ApplicationConfig::default();
    assert_eq!(config.getRouteConflictPolicy(), None);
    config.setRouteConflictPolicy(Some(RouteConflictPolicy::Warn));
    assert_eq!(
        config.getRouteConflictPolicy(),
        Some(RouteConflictPolicy::Warn)
    );
    let per_kind = RouteConflictPolicy::PerKind {
        duplicate: Some(crate::application_config::RouteConflictPolicyLevel::Error),
        shadow: None,
    };
    config.setRouteConflictPolicy(Some(per_kind));
    assert_eq!(config.getRouteConflictPolicy(), Some(per_kind));
    config.setRouteConflictPolicy(None);
    assert_eq!(config.getRouteConflictPolicy(), None);
}
#[test]
fn route_resolution_strategy_default_store_clear() {
    let config = ApplicationConfig::default();
    assert_eq!(config.getRouteResolutionStrategy(), None);
    config.setRouteResolutionStrategy(Some(RouteResolutionStrategy::Specificity));
    assert_eq!(
        config.getRouteResolutionStrategy(),
        Some(RouteResolutionStrategy::Specificity)
    );
    config.setRouteResolutionStrategy(None);
    assert_eq!(config.getRouteResolutionStrategy(), None);
}
#[test]
fn concurrent_configuration_append_preserves_all_entries_and_snapshots() {
    let config = ApplicationConfig::default();
    let before = config.getGlobalPipes();
    std::thread::scope(|s| {
        for _ in 0..8 {
            let config = &config;
            s.spawn(move || {
                for _ in 0..32 {
                    config.addGlobalPipe(Arc::new(pipe()));
                }
            });
        }
    });
    let after = config.getGlobalPipes();
    assert!(before.is_empty());
    assert_eq!(after.len(), 256);
    // No assumption about ordering across unrelated OS threads.
    assert!(
        after
            .iter()
            .all(|entry| entry.is::<crate::pipes::pipes_consumer::PipeTransform>())
    );
}

#[test]
fn invalid_global_enhancer_batch_does_not_publish_valid_prefix() {
    let config = ApplicationConfig::default();
    // Native stand-ins for class descriptors, deferred values and arrays:
    // none is the exact callable trait object required by the registry.
    let invalid: Instance = Arc::new(42u32);
    let deferred: Instance = Arc::new(std::sync::Mutex::new(Box::pin(async { true })));
    let array: Instance = Arc::new(vec![guard()]);
    for bad in [invalid.clone(), deferred, array] {
        assert!(
            config
                .useGlobalGuards(vec![Arc::new(guard()), bad])
                .unwrap_err()
                .to_string()
                .contains("canActivate")
        );
    }
    assert!(
        config
            .useGlobalPipes(vec![Arc::new(pipe()), invalid.clone()])
            .unwrap_err()
            .to_string()
            .contains("transform")
    );
    assert!(
        config
            .useGlobalInterceptors(vec![Arc::new(interceptor()), invalid.clone()])
            .unwrap_err()
            .to_string()
            .contains("intercept")
    );
    assert!(config.getGlobalGuards().is_empty());
    assert!(config.getGlobalPipes().is_empty());
    assert!(config.getGlobalInterceptors().is_empty());
    let mut warnings = Vec::new();
    config.use_global_filters_with_warning(vec![Arc::new(filter()), invalid], |message| {
        warnings.push(message.to_owned())
    });
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("catch"));
    assert_eq!(config.getGlobalFilters().len(), 2);
}
#[test]
fn global_prefix_options_are_published_together() {
    let config = ApplicationConfig::default();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..500 {
                let prefix = format!("prefix-{i}");
                config.set_global_prefix_config(
                    prefix.clone(),
                    GlobalPrefixOptions {
                        exclude: vec![ExcludeRouteMetadata {
                            path: prefix,
                            method: None,
                        }],
                    },
                );
            }
        });
        for _ in 0..500 {
            let (prefix, options) = config.global_prefix_config();
            if let Some(exclude) = options.exclude.first() {
                assert_eq!(prefix, exclude.path);
            } else {
                assert!(prefix.is_empty());
            }
        }
    });
}

#[test]
fn typed_static_guard_callable_and_invalid_filters() {
    use crate::guards::guards_consumer::Guard;
    fn static_guard(
        _: crate::helpers::execution_context_host::ExecutionContextHost,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, String>> + Send>> {
        Box::pin(async { Ok(true) })
    }
    let cfg = ApplicationConfig::default();
    let guard: Guard = Arc::new(static_guard);
    cfg.useGlobalGuards(vec![Arc::new(guard)]).unwrap();
    assert_eq!(cfg.getGlobalGuards().len(), 1);
    assert!(cfg.getCookieSigner().is_none());
    cfg.setCookieSigner(None);
    assert!(cfg.getCookieSigner().is_none());
}

#[test]
fn context_creators_skip_scoped_globals_only_without_request_or_inquirer() {
    use crate::{
        application_config::ScopedApplicationEnhancer,
        constants::EnhancerSubtype as K,
        guards::guards_context_creator::GuardsContextCreator,
        injector::{constants::STATIC_CONTEXT, container::NestContainer,
            instance_wrapper::ContextId, module::Module, module_ref::ModuleRef},
        interceptors::interceptors_context_creator::InterceptorsContextCreator,
        pipes::pipes_context_creator::PipesContextCreator,
        unit_tests::support::executor::block_on,
    };
    struct App;
    let config = ApplicationConfig::default();
    config.useGlobalGuards(vec![Arc::new(guard())]).unwrap();
    config.useGlobalPipes(vec![Arc::new(pipe())]).unwrap();
    config.useGlobalInterceptors(vec![Arc::new(interceptor())]).unwrap();
    // A detached module makes accidental scoped resolution observable.
    let detached = ModuleRef::new(&Arc::new(NestContainer::default()), &Module::new::<App>("App"));
    for kind in [K::Guard, K::Pipe, K::Interceptor] {
        config.addScopedApplicationEnhancers(vec![ScopedApplicationEnhancer {
            kind, module: detached.clone(), adapter: None, providerKey: InjectionToken::named("scoped"),
        }]);
    }
    macro_rules! verify {
        ($creator:expr) => {{
            let get = |ctx, inquirer| block_on($creator.getGlobalMetadataInContext(&config, ctx, inquirer));
            assert_eq!(get(&*STATIC_CONTEXT, false).unwrap().len(), 1);
            assert!(get(&*STATIC_CONTEXT, true).is_err());
            assert!(get(&ContextId::new(), false).is_err());
        }};
    }
    verify!(GuardsContextCreator);
    verify!(PipesContextCreator);
    verify!(InterceptorsContextCreator);
}

#[test]
fn versioning_accepts_lossless_snapshot_and_preserves_empty_and_neutral() {
    let source = ApplicationConfig::default();
    let target = ApplicationConfig::default();
    for defaults in [None, Some(vec![]), Some(vec![None, Some("1".into()), None])] {
        source.enableVersioning((versions(&[]), defaults.clone()));
        let expected = defaults.map(|mut v| { v.truncate(2); v });
        let resolved = source.getVersioning().unwrap();
        assert_eq!(resolved.defaultVersion, expected);
        target.enableVersioning(resolved);
        assert_eq!(target.getVersioning(), source.getVersioning());
        let snapshot = source.getVersioningWithDefault().unwrap();
        target.enableVersioning(snapshot.clone());
        assert_eq!(target.getVersioningWithDefault(), Some(snapshot));
        assert_eq!(target.getVersioningWithDefault().unwrap().1, expected);
    }
}
