use crate::{
    NestFactory, NestFactoryOptions,
    injector::{
        instance_wrapper::{DependencySpec, InjectionToken, Instance, NativeConstructor, Provider},
        lazy_module_loader::{
            lazy_module_loader::LazyModuleLoader,
            lazy_module_loader_options_interface::LazyModuleLoaderLoadOptions,
        },
        module::ProviderRegistration,
    },
    interfaces::{ModuleDefinition, ModuleMetadata, NativeProvider},
    unit_tests::support::executor::block_on,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};
#[derive(Default)]
struct Root;
#[derive(Default)]
struct Lazy;
#[derive(Default)]
struct Bad;
fn factory(
    name: &str,
    deps: Vec<DependencySpec>,
    f: impl Fn(Vec<Option<Instance>>) -> Result<Instance, String> + Send + Sync + 'static,
) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::custom(
        InjectionToken::named(name),
        name,
        Provider::Factory {
            inject: deps.iter().map(|d| d.token.clone()).collect(),
        },
    ))
    .with_constructor(NativeConstructor::sync(deps, f))
}
fn options() -> LazyModuleLoaderLoadOptions {
    LazyModuleLoaderLoadOptions { logger: false }
}
#[test]
fn concurrent_load_executes_factory_once_preserves_root() {
    let original = Arc::new(17u32);
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers.push(NativeProvider::value(
        InjectionToken::named("original"),
        "original",
        original.clone(),
    ));
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        NestFactoryOptions {
            workers: 4,
            ..Default::default()
        },
    ))
    .unwrap();
    let loader = app
        .get(
            &InjectionToken::of::<LazyModuleLoader>(),
            Default::default(),
        )
        .unwrap()
        .one()
        .unwrap()
        .downcast::<LazyModuleLoader>()
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    let mut lazy = ModuleMetadata::new::<Lazy>("Lazy");
    lazy.providers.push(factory("lazy", vec![], move |_| {
        n.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(29u32))
    }));
    let definition = ModuleDefinition::static_module(lazy);
    thread::scope(|s| {
        let handles = (0..8)
            .map(|_| {
                s.spawn(|| {
                    let result =
                        block_on(loader.load(|| async { Ok(definition.clone()) }, options()))
                            .unwrap();
                    result
                        .get(&InjectionToken::named("lazy"), Default::default())
                        .unwrap()
                        .one()
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let results = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>();
        assert!(results.iter().all(|x| Arc::ptr_eq(x, &results[0])));
    });
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let old = app
        .get(&InjectionToken::named("original"), Default::default())
        .unwrap()
        .one()
        .unwrap()
        .downcast::<u32>()
        .unwrap();
    assert!(Arc::ptr_eq(&old, &original));
}
#[test]
fn failed_load_rolls_back_and_can_retry() {
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        NestFactoryOptions {
            context: crate::injector::container::ContextOptions {
                snapshot: true,
                ..Default::default()
            },
            ..Default::default()
        },
    ))
    .unwrap();
    let loader = app
        .get(
            &InjectionToken::of::<LazyModuleLoader>(),
            Default::default(),
        )
        .unwrap()
        .one()
        .unwrap()
        .downcast::<LazyModuleLoader>()
        .unwrap();
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.providers.push(factory(
        "bad",
        vec![DependencySpec::required(InjectionToken::named("missing"))],
        |_| panic!("must not execute"),
    ));
    assert!(
        block_on(loader.load(
            || async { Ok(ModuleDefinition::static_module(bad)) },
            options()
        ))
        .is_err()
    );
    let graph = app.container().serializedGraph().toJSON();
    assert_eq!(
        graph.status,
        crate::inspector::serialized_graph::SerializedGraphStatus::Partial
    );
    assert!(graph.nodes.values().any(|node| node.label == "Root"));
    assert!(
        !graph
            .nodes
            .values()
            .any(|node| node.label == "Bad" || node.label == "bad")
    );
    let mut good = ModuleMetadata::new::<Bad>("Bad");
    good.providers.push(NativeProvider::value(
        InjectionToken::named("good"),
        "good",
        Arc::new(3usize),
    ));
    let m = block_on(loader.load(
        || async { Ok(ModuleDefinition::static_module(good)) },
        options(),
    ))
    .unwrap();
    assert_eq!(
        *m.get(&InjectionToken::named("good"), Default::default())
            .unwrap()
            .one()
            .unwrap()
            .downcast::<usize>()
            .unwrap(),
        3
    );
}

#[derive(Default)]
struct Shared;
#[derive(Default)]
struct Consumer;
#[derive(Default)]
struct Replacement;
#[derive(Default)]
struct Sibling;

fn application(
    options: NestFactoryOptions,
) -> crate::nest_application_context::NestApplicationContext {
    block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        options,
    ))
    .unwrap()
}
fn app_loader(
    app: &crate::nest_application_context::NestApplicationContext,
) -> Arc<LazyModuleLoader> {
    app.get(
        &InjectionToken::of::<LazyModuleLoader>(),
        Default::default(),
    )
    .unwrap()
    .one()
    .unwrap()
    .downcast::<LazyModuleLoader>()
    .unwrap()
}
fn get_u32(module: &crate::injector::module_ref::ModuleRef, name: &str) -> Arc<u32> {
    module
        .get(&InjectionToken::named(name), Default::default())
        .unwrap()
        .one()
        .unwrap()
        .downcast::<u32>()
        .unwrap()
}
fn load_def(
    loader: &LazyModuleLoader,
    definition: ModuleDefinition,
) -> Result<crate::injector::module_ref::ModuleRef, String> {
    block_on(loader.load(|| async { Ok(definition) }, options()))
}
fn shared_definition(global: bool, count: Arc<AtomicUsize>) -> ModuleDefinition {
    let mut shared = ModuleMetadata::new::<Shared>("Shared");
    shared.global = global;
    shared.providers.push(factory("shared", vec![], move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(7u32))
    }));
    shared.exports.push(InjectionToken::named("shared"));
    ModuleDefinition::dynamic_module(shared)
}
fn consumer_definition(imports: Vec<ModuleDefinition>) -> ModuleDefinition {
    let mut consumer = ModuleMetadata::new::<Consumer>("Consumer");
    consumer.imports = imports;
    consumer.providers.push(factory(
        "consumer",
        vec![DependencySpec::required(InjectionToken::named("shared"))],
        |args| Ok(args[0].clone().unwrap()),
    ));
    ModuleDefinition::static_module(consumer)
}
#[test]
fn loader_handles_share_gate_and_wait_for_import_build() {
    let app = application(Default::default());
    let loader = app_loader(&app);
    let second = LazyModuleLoader::new(app.container(), 2);
    let count = Arc::new(AtomicUsize::new(0));
    let shared = shared_definition(false, count.clone());
    let consumer = consumer_definition(vec![shared.clone()]);
    let start = std::sync::Barrier::new(2);
    let (a, b) = thread::scope(|s| {
        let a = s.spawn(|| {
            start.wait();
            load_def(&loader, consumer).unwrap()
        });
        let b = s.spawn(|| {
            start.wait();
            load_def(&second, shared).unwrap()
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    // Inspect both published modules after the two structural writes settle.
    let a = get_u32(&a, "consumer");
    let b = get_u32(&b, "shared");
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
#[test]
fn silent_load_does_not_change_application_logger_or_subsequent_loads() {
    let messages = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let sink = messages.clone();
    let app = application(NestFactoryOptions {
        context: crate::injector::container::ContextOptions {
            logger: crate::nest_application_context::LoggerOptions {
                sink: Some(Arc::new(move |s| sink.lock().unwrap().push(s.to_owned()))),
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    });
    let loader = app_loader(&app);
    messages.lock().unwrap().clear();
    thread::scope(|s| {
        for definition in [
            ModuleDefinition::static_module(ModuleMetadata::new::<Lazy>("SilentA")),
            ModuleDefinition::static_module(ModuleMetadata::new::<Shared>("SilentB")),
        ] {
            let loader = &loader;
            s.spawn(move || {
                load_def(loader, definition).unwrap();
            });
        }
    });
    assert!(messages.lock().unwrap().is_empty());
    block_on(loader.load(
        || async {
            Ok(ModuleDefinition::static_module(ModuleMetadata::new::<
                Sibling,
            >("Loud")))
        },
        Default::default(),
    ))
    .unwrap();
    assert!(
        messages
            .lock()
            .unwrap()
            .iter()
            .any(|s| s == "Loud dependencies initialized")
    );
}
#[test]
fn lazy_overrides_preserve_existing_replacement_and_retry_new_failure() {
    use crate::interfaces::module_override_interface::ModuleOverride;
    let original = ModuleDefinition::static_module(ModuleMetadata::new::<Shared>("Original"));
    let mut replacement = ModuleMetadata::new::<Replacement>("Replacement");
    replacement.providers.push(NativeProvider::value(
        InjectionToken::named("shared"),
        "shared",
        Arc::new(31u32),
    ));
    replacement.exports.push(InjectionToken::named("shared"));
    let replacement = ModuleDefinition::static_module(replacement);
    let app = application(NestFactoryOptions {
        overrides: vec![ModuleOverride {
            moduleToReplace: original.clone(),
            newModule: replacement,
        }],
        ..Default::default()
    });
    let loader = app_loader(&app);
    let first = load_def(&loader, original.clone()).unwrap();
    let value = get_u32(&first, "shared");
    assert_eq!(*value, 31);
    let consumer = load_def(&loader, consumer_definition(vec![original.clone()])).unwrap();
    assert!(Arc::ptr_eq(&value, &get_u32(&consumer, "consumer")));
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.imports.push(original.clone());
    bad.providers.push(factory(
        "broken",
        vec![],
        |_| Err("expected failure".into()),
    ));
    assert!(load_def(&loader, ModuleDefinition::static_module(bad)).is_err());
    assert!(Arc::ptr_eq(
        &value,
        &get_u32(&load_def(&loader, original).unwrap(), "shared")
    ));
    let good = ModuleMetadata::new::<Bad>("Bad");
    assert!(load_def(&loader, ModuleDefinition::static_module(good)).is_ok());
}
#[test]
fn prescanned_dynamic_imports_are_initialized_once_and_keep_global_visibility() {
    let app = application(Default::default());
    let loader = app_loader(&app);
    let count = Arc::new(AtomicUsize::new(0));
    let global = shared_definition(true, count.clone());
    load_def(&loader, global.clone()).unwrap();
    let mut child = ModuleMetadata::new::<Consumer>("Consumer");
    child.providers.push(factory(
        "consumer",
        vec![DependencySpec::required(InjectionToken::named("shared"))],
        |v| Ok(v[0].clone().unwrap()),
    ));
    let child = ModuleDefinition::dynamic_module(child);
    let mut parent = ModuleMetadata::new::<Lazy>("Lazy");
    parent.imports.push(child.clone());
    let parent = ModuleDefinition::dynamic_module(parent);
    block_on(app.container().addModule(&parent)).unwrap();
    assert!(load_def(&loader, parent.clone()).is_ok());
    let loaded = load_def(&loader, child.clone()).unwrap();
    assert_eq!(*get_u32(&loaded, "consumer"), 7);
    assert!(load_def(&loader, parent).is_ok());
    assert!(Arc::ptr_eq(
        &get_u32(&loaded, "consumer"),
        &get_u32(&load_def(&loader, child).unwrap(), "consumer")
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
#[test]
fn scan_failure_rolls_back_parent_and_sibling_without_evicting_existing_import() {
    use crate::interfaces::module_definition_interface::ForwardReference;
    let app = application(Default::default());
    let loader = app_loader(&app);
    let count = Arc::new(AtomicUsize::new(0));
    let shared = shared_definition(false, count.clone());
    let existing = get_u32(&load_def(&loader, shared.clone()).unwrap(), "shared");
    let before = app.container().getModules().len();
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.imports = vec![
        shared.clone(),
        ModuleDefinition::dynamic_module(ModuleMetadata::new::<Sibling>("Sibling")),
        ModuleDefinition::Forward(ForwardReference::new(|| Err("scan failed".into()))),
    ];
    assert_eq!(
        load_def(&loader, ModuleDefinition::static_module(bad))
            .err()
            .unwrap(),
        "scan failed"
    );
    assert_eq!(app.container().getModules().len(), before);
    assert!(Arc::ptr_eq(
        &existing,
        &get_u32(&load_def(&loader, shared).unwrap(), "shared")
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(
        load_def(
            &loader,
            ModuleDefinition::static_module(ModuleMetadata::new::<Bad>("Bad"))
        )
        .is_ok()
    );
}
#[test]
fn failed_global_and_dynamic_sibling_are_rolled_back_then_rebuilt() {
    let app = application(Default::default());
    let loader = app_loader(&app);
    let before = app.container().getModules().len();
    let count = Arc::new(AtomicUsize::new(0));
    let shared = shared_definition(true, count.clone());
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.global = true;
    bad.providers
        .push(factory("broken", vec![], |_| Err("bad factory".into())));
    let bad = ModuleDefinition::dynamic_module(bad);
    let mut parent = ModuleMetadata::new::<Lazy>("Lazy");
    parent.imports = vec![shared.clone(), bad];
    assert!(load_def(&loader, ModuleDefinition::dynamic_module(parent)).is_err());
    assert_eq!(app.container().getModules().len(), before);
    assert!(app.container().getModules().values().iter().all(|m| {
        m.imports()
            .iter()
            .all(|i| app.container().getModuleByKey(&i.token()).is_some())
    }));
    let good = load_def(&loader, shared).unwrap();
    assert_eq!(*get_u32(&good, "shared"), 7);
    assert_eq!(
        *get_u32(
            &load_def(&loader, consumer_definition(vec![])).unwrap(),
            "consumer"
        ),
        7
    );
}
#[test]
fn loader_callback_error_and_failed_global_enhancer_do_not_publish_modules() {
    let app = application(Default::default());
    let loader = app_loader(&app);
    let before = app.container().getModules().len();
    let result = block_on(loader.load(|| async { Err("callback failed".into()) }, options()));
    assert_eq!(result.err().unwrap(), "callback failed");
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.providers.push(NativeProvider::value(
        InjectionToken::named("APP_GUARD"),
        "APP_GUARD",
        Arc::new(()),
    ));
    assert!(load_def(&loader, ModuleDefinition::static_module(bad)).is_err());
    assert_eq!(app.container().getModules().len(), before);
}
#[test]
fn cancelled_caller_does_not_abandon_in_flight_build() {
    use std::{
        future::Future,
        task::{Context, Waker},
    };
    let app = application(Default::default());
    let loader = app_loader(&app);
    let (tx, rx) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let wait = std::sync::Mutex::new(wait);
    let mut metadata = ModuleMetadata::new::<Lazy>("Lazy");
    metadata.providers.push(factory("lazy", vec![], move |_| {
        tx.send(()).unwrap();
        wait.lock()
            .unwrap()
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        Ok(Arc::new(99u32))
    }));
    let def = ModuleDefinition::static_module(metadata);
    let mut first = Box::pin(loader.load(|| async { Ok(def.clone()) }, options()));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    drop(first);
    release.send(()).unwrap();
    assert_eq!(*get_u32(&load_def(&loader, def).unwrap(), "lazy"), 99);
}
#[test]
fn failed_lazy_consumer_detaches_dependency_edges_from_retained_provider() {
    let app = application(Default::default());
    let loader = app_loader(&app);
    let shared = shared_definition(false, Arc::new(AtomicUsize::new(0)));
    load_def(&loader, shared.clone()).unwrap();
    let token = block_on(app.container().getModuleCompiler().compile(&shared))
        .unwrap()
        .token;
    let wrapper = app
        .container()
        .getModuleByKey(&token)
        .unwrap()
        .getProviderByKey(&InjectionToken::named("shared"))
        .unwrap();
    let before = wrapper.getDependents().len();
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.imports.push(shared);
    bad.providers.push(factory(
        "broken",
        vec![DependencySpec::required(InjectionToken::named("shared"))],
        |_| Err("bad factory".into()),
    ));
    assert!(load_def(&loader, ModuleDefinition::static_module(bad)).is_err());
    assert_eq!(wrapper.getDependents().len(), before);
}

#[test]
fn scanned_but_unbuilt_module_is_not_treated_as_ready() {
    use crate::injector::container::NestContainer;
    use crate::scanner::DependenciesScanner;
    let container = Arc::new(NestContainer::default());
    let mut metadata = ModuleMetadata::new::<Lazy>("Lazy");
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    metadata.providers.push(factory("lazy", vec![], move |_| {
        n.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(8u32))
    }));
    let def = ModuleDefinition::static_module(metadata);
    let module = block_on(DependenciesScanner::new(container.clone()).scan(&def, &[])).unwrap();
    assert!(!module.is_bootstrap_ready());
    let provider = module
        .getProviderByKey(&InjectionToken::named("lazy"))
        .unwrap();
    let loader = LazyModuleLoader::new(&container, 2);
    let loaded = load_def(&loader, def.clone()).unwrap();
    assert!(module.is_bootstrap_ready());
    assert!(Arc::ptr_eq(
        &provider,
        &module
            .getProviderByKey(&InjectionToken::named("lazy"))
            .unwrap()
    ));
    assert_eq!(*get_u32(&loaded, "lazy"), 8);
    assert_eq!(*get_u32(&load_def(&loader, def).unwrap(), "lazy"), 8);
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
#[test]
fn failed_override_rolls_back_new_registration_and_can_retry_same_definition() {
    use crate::interfaces::module_override_interface::ModuleOverride;
    let original = ModuleDefinition::static_module(ModuleMetadata::new::<Shared>("Original"));
    let mut replacement = ModuleMetadata::new::<Replacement>("Replacement");
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    replacement
        .providers
        .push(factory("replacement", vec![], move |_| {
            if n.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("first attempt".into())
            } else {
                Ok(Arc::new(44u32))
            }
        }));
    let app = application(NestFactoryOptions {
        overrides: vec![ModuleOverride {
            moduleToReplace: original.clone(),
            newModule: ModuleDefinition::static_module(replacement),
        }],
        ..Default::default()
    });
    let loader = app_loader(&app);
    let before = app.container().getModules().len();
    assert!(load_def(&loader, original.clone()).is_err());
    assert_eq!(app.container().getModules().len(), before);
    assert_eq!(
        *get_u32(&load_def(&loader, original.clone()).unwrap(), "replacement"),
        44
    );
    assert_eq!(
        *get_u32(&load_def(&loader, original).unwrap(), "replacement"),
        44
    );
    assert_eq!(count.load(Ordering::SeqCst), 2);
}
#[test]
fn overlapping_failed_scan_preserves_in_flight_shared_build_and_retry() {
    use crate::interfaces::module_definition_interface::ForwardReference;
    let app = application(Default::default());
    let loader = app_loader(&app);
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = std::sync::Mutex::new(release_rx);
    let mut shared = ModuleMetadata::new::<Shared>("Shared");
    shared.providers.push(factory("shared", vec![], move |_| {
        entered_tx.send(()).unwrap();
        release_rx
            .lock()
            .unwrap()
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        Ok(Arc::new(8u32))
    }));
    shared.exports.push(InjectionToken::named("shared"));
    let shared = ModuleDefinition::dynamic_module(shared);
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.imports = vec![
        shared.clone(),
        ModuleDefinition::Forward(ForwardReference::new(|| Err("broken import".into()))),
    ];
    let result = thread::scope(|s| {
        let a = s.spawn(|| load_def(&loader, shared.clone()).unwrap());
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let loader_ref = &loader;
        let b = s.spawn(move || {
            block_on(loader_ref.load(
                || async {
                    start_tx.send(()).unwrap();
                    Ok(ModuleDefinition::static_module(bad))
                },
                options(),
            ))
        });
        start_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        release_tx.send(()).unwrap();
        let a = a.join().unwrap();
        assert_eq!(b.join().unwrap().err().unwrap(), "broken import");
        a
    });
    assert!(Arc::ptr_eq(
        &get_u32(&result, "shared"),
        &get_u32(&load_def(&loader, shared).unwrap(), "shared")
    ));
    assert!(
        load_def(
            &loader,
            ModuleDefinition::static_module(ModuleMetadata::new::<Bad>("Bad"))
        )
        .is_ok()
    );
}
#[test]
fn failed_late_build_drains_slow_provider_and_removes_discovery_and_transient_slots() {
    use crate::discovery::discoverable_meta_host_collection::DiscoverableMetaHostCollection;
    use crate::injector::instance_wrapper::Scope;
    use std::{any::TypeId, time::Duration};
    struct Discovered;
    let app = application(Default::default());
    let loader = app_loader(&app);
    let mut metadata = ModuleMetadata::new::<Shared>("Shared");
    let mut transient = factory("transient", vec![], |_| Ok(Arc::new(77u32)));
    transient.registration.scope = Scope::TRANSIENT;
    metadata.providers.push(transient);
    metadata.exports.push(InjectionToken::named("transient"));
    let shared = ModuleDefinition::static_module(metadata);
    load_def(&loader, shared.clone()).unwrap();
    let token = block_on(app.container().getModuleCompiler().compile(&shared))
        .unwrap()
        .token;
    let retained = app
        .container()
        .getModuleByKey(&token)
        .unwrap()
        .getProviderByKey(&InjectionToken::named("transient"))
        .unwrap();
    let done = Arc::new(AtomicUsize::new(0));
    let n = done.clone();
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.imports.push(shared);
    let slow = NativeProvider::new(ProviderRegistration::class::<Discovered>(
        "Discovered",
        Scope::DEFAULT,
        None,
    ))
    .with_constructor(NativeConstructor::sync(
        vec![DependencySpec::required(InjectionToken::named("transient"))],
        move |_| {
            thread::sleep(Duration::from_millis(30));
            n.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(Discovered))
        },
    ));
    DiscoverableMetaHostCollection::addClassMetaHostLink(
        TypeId::of::<Discovered>(),
        "cp31_lazy_discoverable",
    );
    bad.providers.push(slow);
    bad.providers
        .push(factory("broken", vec![], |_| Err("broken".into())));
    assert!(load_def(&loader, ModuleDefinition::static_module(bad)).is_err());
    assert_eq!(done.load(Ordering::SeqCst), 1); // worker joined before rollback
    assert!(retained.getDependents().is_empty());
    assert!(retained.getStaticTransientInstances().is_empty());
    assert!(
        DiscoverableMetaHostCollection::getProvidersByMetaKey(
            &app.container().getModules(),
            "cp31_lazy_discoverable"
        )
        .is_empty()
    );
}

#[test]
fn recursive_lazy_load_in_constructor_returns_error_instead_of_deadlocking() {
    let app = application(Default::default());
    let loader = app_loader(&app);
    let nested = loader.clone();
    let mut metadata = ModuleMetadata::new::<Lazy>("Lazy");
    metadata.providers.push(factory("lazy", vec![], move |_| {
        let failure = load_def(
            &nested,
            ModuleDefinition::static_module(ModuleMetadata::new::<Shared>("Shared")),
        )
        .err()
        .unwrap();
        assert!(failure.contains("recursive lazy loading"));
        Err(failure)
    }));
    let before = app.container().getModules().len();
    assert!(
        load_def(&loader, ModuleDefinition::static_module(metadata))
            .err()
            .unwrap()
            .contains("recursive lazy loading")
    );
    assert_eq!(app.container().getModules().len(), before);
    assert!(
        load_def(
            &loader,
            ModuleDefinition::static_module(ModuleMetadata::new::<Lazy>("Lazy"))
        )
        .is_ok()
    );
}

#[test]
fn failed_lazy_provider_enhancer_removes_retained_transient_slots() {
    use crate::injector::instance_wrapper::Scope;
    use crate::scanner::DependenciesScanner;
    use std::time::Duration;
    let app = application(NestFactoryOptions {
        workers: 4,
        ..Default::default()
    });
    let loader = app_loader(&app);
    let container = app.container();
    let mut shared = ModuleMetadata::new::<Shared>("Shared");
    let mut transient = factory("logger", vec![], |_| Ok(Arc::new(7u32)));
    transient.registration.scope = Scope::TRANSIENT;
    shared.providers.push(transient);
    shared.exports.push(InjectionToken::named("logger"));
    let shared = ModuleDefinition::static_module(shared);
    load_def(&loader, shared.clone()).unwrap();
    let key = block_on(container.getModuleCompiler().compile(&shared))
        .unwrap()
        .token;
    let logger = container
        .getModuleByKey(&key)
        .unwrap()
        .getProviderByKey(&InjectionToken::named("logger"))
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.imports.push(shared);
    bad.providers
        .push(factory("host", vec![], |_| Ok(Arc::new(9u32))));
    let n = calls.clone();
    bad.providers.push(factory("broken", vec![], move |_| {
        // Give the host/enhancer job time to finish before this fails.
        let start = std::time::Instant::now();
        while n.load(Ordering::SeqCst) == 0 && start.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(1));
        }
        Err("late failure".into())
    }));
    let def = ModuleDefinition::static_module(bad);
    // Native explicit provider-enhancer metadata, equivalent to the JS decorator.
    let scanner = DependenciesScanner::new(container.clone());
    let modules = block_on(scanner.scan_lazy_modules(&def, &[])).unwrap();
    let target = modules[0].clone();
    block_on(scanner.scanModulesForDependencies(std::slice::from_ref(&target), &[])).unwrap();
    target.addCoreProviders(container);
    let enhancer_calls = calls.clone();
    let mut enhancer = factory(
        "interceptor",
        vec![DependencySpec::required(InjectionToken::named("logger"))],
        move |_| {
            enhancer_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(8u32))
        },
    );
    enhancer.registration.scope = Scope::TRANSIENT;
    let wrapper = target.addInjectable(enhancer.registration, None);
    target.getProviderByKey(&InjectionToken::named("host")).unwrap()
        .addEnhancerMetadata(wrapper.clone());
    wrapper.set_native_constructor(enhancer.constructor.take().unwrap());
    let before = logger.getDependents().len();
    assert!(load_def(&loader, def).is_err());
    assert!(calls.load(Ordering::SeqCst) > 0);
    assert!(logger.getStaticTransientInstances().is_empty());
    assert!(logger.getDependents().len() <= before);
    assert!(!target.is_bootstrap_ready());
    assert!(
        container
            .getModuleByKey(&target.token())
            .is_some_and(|m| Arc::ptr_eq(&m, &target))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_concurrent_lazy_loads_and_retry() {
    let app = NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        Default::default(),
    )
    .await
    .unwrap();
    let loader = app_loader(&app);
    let count = Arc::new(AtomicUsize::new(0));
    let shared = shared_definition(false, count.clone());
    let (one, two) = tokio::join!(
        loader.load(|| async { Ok(shared.clone()) }, options()),
        loader.load(|| async { Ok(shared.clone()) }, options())
    );
    assert!(Arc::ptr_eq(
        &get_u32(&one.unwrap(), "shared"),
        &get_u32(&two.unwrap(), "shared")
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let mut bad = ModuleMetadata::new::<Bad>("Bad");
    bad.providers
        .push(factory("broken", vec![], |_| Err("bad factory".into())));
    assert!(
        loader
            .load(
                || async { Ok(ModuleDefinition::static_module(bad)) },
                options()
            )
            .await
            .is_err()
    );
    assert!(
        loader
            .load(
                || async {
                    Ok(ModuleDefinition::static_module(ModuleMetadata::new::<Bad>(
                        "Bad",
                    )))
                },
                options()
            )
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn overlapping_failure_is_shared_then_next_call_retries() {
    let app = NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        Default::default(),
    ).await.unwrap();
    let loader = app_loader(&app);
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let mut lazy = ModuleMetadata::new::<Lazy>("Lazy");
    lazy.providers.push(factory("once", vec![], move |_| {
        if observed.fetch_add(1, Ordering::SeqCst) == 0 {
            Err("first load failed".into())
        } else {
            Ok(Arc::new(17u32))
        }
    }));
    let definition = ModuleDefinition::static_module(lazy);
    let load = || loader.load(|| async { Ok(definition.clone()) }, options());
    let (a,b) = tokio::join!(load(), load());
    let message = a.err().unwrap();
    assert!(message.contains("first load failed"));
    assert_eq!(b.err().unwrap(), message);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let reference = load().await.unwrap();
    assert_eq!(*get_u32(&reference, "once"), 17);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
