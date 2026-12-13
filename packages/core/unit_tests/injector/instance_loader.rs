use crate::injector::{
    constants::STATIC_CONTEXT,
    container::{ContextOptions, NestContainer},
    injector::Injector,
    instance_loader::InstanceLoader,
    instance_wrapper::{
        DependencySpec, InjectionToken, Instance, NativeConstructor, Provider, Scope,
    },
    module::{HostCollection, Module, ProviderRegistration},
};
use crate::inspector::{
    interfaces::{
        edge_interface::EdgeMetadata, edge_interface::InjectionType,
        serialized_graph_metadata_interface::GraphCause,
    },
    serialized_graph::SerializedGraphStatus,
};
use crate::interfaces::module_definition_interface::{
    ModuleDefinition, ModuleMetadata, NativeProvider,
};
use crate::scanner::DependenciesScanner;
use crate::unit_tests::support::executor::block_on;
use std::{
    future::Future,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Waker},
    thread,
    time::{Duration, Instant},
};
#[derive(Default)]
struct Root;
#[derive(Default)]
struct Child;
struct ProviderA;
struct InjectableA;
struct ControllerA;
fn scan(metadata: ModuleMetadata, options: ContextOptions) -> (Arc<NestContainer>, Arc<Module>) {
    let container = Arc::new(NestContainer::new(None, options));
    let module = block_on(
        DependenciesScanner::new(container.clone())
            .scan(&ModuleDefinition::static_module(metadata), &[]),
    )
    .unwrap();
    (container, module)
}
fn class<T: 'static>(scope: Scope, constructor: NativeConstructor) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::class::<T>(
        std::any::type_name::<T>(),
        scope,
        None,
    ))
    .with_constructor(constructor)
}
fn dep<T: 'static>() -> DependencySpec {
    DependencySpec::required(InjectionToken::of::<T>())
}
fn named_factory(name: &str, constructor: NativeConstructor) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::custom(
        InjectionToken::named(name),
        name,
        Provider::Factory {
            inject: constructor
                .dependencies
                .iter()
                .map(|d| d.token.clone())
                .collect(),
        },
    ))
    .with_constructor(constructor)
}
fn add_provider(container: &NestContainer, module: &Module, provider: NativeProvider) {
    container.addProvider(provider, &module.token()).unwrap();
}
fn loader(container: &Arc<NestContainer>, workers: usize) -> InstanceLoader {
    InstanceLoader::new(container.clone(), Injector::new(container.clone()), workers)
}
#[test]
fn bootstrap_prototypes_all_collections_and_constructs_in_module_phases() {
    let mut metadata = ModuleMetadata::new::<Root>("Root");
    metadata.imports.push(ModuleDefinition::static_module(
        ModuleMetadata::new::<Child>("Child"),
    ));
    let (container, module) = scan(
        metadata,
        ContextOptions {
            snapshot: true,
            ..Default::default()
        },
    );
    let child = module
        .imports()
        .into_iter()
        .find(|m| m.name() == "Child")
        .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let constructed = Arc::new(AtomicUsize::new(0));
    let protos = Arc::new(AtomicUsize::new(0));
    // Explicit safe prototype factories: every registered job sees all six
    // prototypes before any constructor starts, including cross-module jobs.
    for m in [&module, &child] {
        macro_rules! make {
            ($ty:ty, $label:literal, $deps:expr) => {{
                let mut p = class::<$ty>(
                    Scope::DEFAULT,
                    NativeConstructor::sync($deps, {
                        let calls = calls.clone();
                        let protos = protos.clone();
                        let constructed = constructed.clone();
                        let module_name = m.name().to_owned();
                        move |_| {
                            assert_eq!(protos.load(Ordering::SeqCst), 6);
                            calls.lock().unwrap().push((module_name.clone(), $label));
                            constructed.fetch_add(1, Ordering::SeqCst);
                            Ok(Arc::new(<$ty>::default_for_test()) as Instance)
                        }
                    }),
                );
                if let Provider::Class {
                    metatype: crate::injector::instance_wrapper::Metatype::Class { prototype, .. },
                    ..
                } = &mut p.registration.provider
                {
                    *prototype = Some(Arc::new({
                        let protos = protos.clone();
                        move || {
                            protos.fetch_add(1, Ordering::SeqCst);
                            Arc::new(<$ty>::default_for_test()) as Instance
                        }
                    }));
                }
                p
            }};
        }
        add_provider(&container, m, make!(ProviderA, "provider", vec![]));
        container
            .addInjectable(
                make!(InjectableA, "injectable", vec![dep::<ProviderA>()]),
                &m.token(),
                None,
            )
            .unwrap();
        container
            .addController(
                make!(ControllerA, "controller", vec![dep::<ProviderA>()]),
                &m.token(),
            )
            .unwrap();
    }
    let logs = Arc::new(Mutex::new(Vec::new()));
    let mut loader = loader(&container, 3);
    loader.setLogger(Some(Arc::new({
        let logs = logs.clone();
        move |name| logs.lock().unwrap().push(name.to_owned())
    })));
    block_on(loader.createInstancesOfDependencies(None)).unwrap();
    assert_eq!(constructed.load(Ordering::SeqCst), 6);
    for module_name in ["Root", "Child"] {
        let phases = calls.lock().unwrap().iter()
            .filter(|(name, _)| name == module_name)
            .map(|(_, phase)| *phase)
            .collect::<Vec<_>>();
        assert_eq!(phases, ["provider", "injectable", "controller"]);
    }
    let mut initialized = logs.lock().unwrap().clone();
    initialized.sort();
    assert_eq!(initialized, vec!["Child", "Root"]);
    let graph = container.serializedGraph().toJSON();
    assert_eq!(graph.status, SerializedGraphStatus::Complete);
    for m in [&module, &child] {
        let provider = m
            .getProviderByKey(&InjectionToken::of::<ProviderA>())
            .unwrap();
        for (collection, token) in [
            (HostCollection::Providers, InjectionToken::of::<ProviderA>()),
            (
                HostCollection::Injectables,
                InjectionToken::of::<InjectableA>(),
            ),
            (
                HostCollection::Controllers,
                InjectionToken::of::<ControllerA>(),
            ),
        ] {
            let w = m.getWrapper(&token, collection).unwrap();
            assert!(
                w.getInstanceByContextId(&STATIC_CONTEXT, None)
                    .lock()
                    .unwrap()
                    .isResolved
            );
            assert!(graph.nodes.contains_key(w.id()));
            if collection != HostCollection::Providers {
                assert!(graph.edges.values().any(|e|e.source==w.id()&&e.target==provider.id()&&matches!(&e.metadata,EdgeMetadata::ClassToClass(m) if m.injectionType==InjectionType::Constructor)));
            }
        }
    }
    block_on(loader.createInstancesOfDependencies(None)).unwrap();
    assert_eq!(constructed.load(Ordering::SeqCst), 6);
}
impl ProviderA {
    fn default_for_test() -> Self {
        Self
    }
}
impl InjectableA {
    fn default_for_test() -> Self {
        Self
    }
}
impl ControllerA {
    fn default_for_test() -> Self {
        Self
    }
}
#[test]
fn loader_preflight_failure_marks_partial_graph_without_running_factories() {
    let (container, module) = scan(
        ModuleMetadata::new::<Root>("Root"),
        ContextOptions {
            snapshot: true,
            ..Default::default()
        },
    );
    let calls = Arc::new(AtomicUsize::new(0));
    add_provider(
        &container,
        &module,
        named_factory(
            "good",
            NativeConstructor::sync(vec![], {
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Arc::new(1usize))
                }
            }),
        ),
    );
    add_provider(
        &container,
        &module,
        named_factory(
            "invalid",
            NativeConstructor::sync(
                vec![DependencySpec::required(InjectionToken::named("missing"))],
                |_| panic!("must not construct"),
            ),
        ),
    );
    let error = block_on(loader(&container, 4).createInstancesOfDependencies(None)).unwrap_err();
    assert!(error.contains("missing"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let graph = container.serializedGraph().toJSON();
    assert_eq!(graph.status, SerializedGraphStatus::Partial);
    assert!(matches!(
        graph.metadata.unwrap().cause,
        GraphCause::UnknownDependenciesStructured { context, moduleId, nodeId }
            if context.name == Some(InjectionToken::named("missing"))
                && context.index == Some(0)
                && moduleId.as_deref() == Some(module.id())
                && nodeId.is_some()
    ));
    assert!(graph.nodes.contains_key(module.id()));
    add_provider(
        &container,
        &module,
        NativeProvider::value(
            InjectionToken::named("missing"),
            "missing",
            Arc::new(2usize),
        ),
    );
    // Replace invalid factory with a real implementation (not a test stub).
    add_provider(
        &container,
        &module,
        named_factory(
            "invalid",
            NativeConstructor::sync(
                vec![DependencySpec::required(InjectionToken::named("missing"))],
                |args| Ok(args[0].clone().unwrap()),
            ),
        ),
    );
    block_on(loader(&container, 2).createInstancesOfDependencies(None)).unwrap();
    assert_eq!(
        container.serializedGraph().toJSON().status,
        SerializedGraphStatus::Complete
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
#[test]
fn loader_subset_deduplicates_modules_and_preserves_full_snapshot() {
    let mut metadata = ModuleMetadata::new::<Root>("Root");
    metadata.imports.push(ModuleDefinition::static_module(
        ModuleMetadata::new::<Child>("Child"),
    ));
    let (container, module) = scan(
        metadata,
        ContextOptions {
            snapshot: true,
            ..Default::default()
        },
    );
    let child = module
        .imports()
        .into_iter()
        .find(|m| m.name() == "Child")
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    add_provider(
        &container,
        &child,
        named_factory(
            "child provider",
            NativeConstructor::sync(vec![], {
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Arc::new(1usize))
                }
            }),
        ),
    );
    let logs = Arc::new(Mutex::new(Vec::new()));
    let mut loader = loader(&container, 0);
    loader.setLogger(Some(Arc::new({
        let logs = logs.clone();
        move |s| logs.lock().unwrap().push(s.to_owned())
    })));
    block_on(loader.createInstancesOfDependencies(Some(vec![module.clone(), module.clone()])))
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(*logs.lock().unwrap(), vec!["Root"]);
    block_on(loader.createInstancesOfDependencies(Some(vec![child.clone()]))).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let graph = container.serializedGraph().toJSON();
    assert!(graph.nodes.contains_key(module.id()) && graph.nodes.contains_key(child.id()));
    assert_eq!(*logs.lock().unwrap(), vec!["Root", "Child"]);
    container.removeModules(std::slice::from_ref(&child));
    assert!(block_on(loader.createInstancesOfDependencies(Some(vec![child]))).is_err());
}
#[test]
fn loader_bounds_parallel_jobs_and_reports_first_rejection() {
    let (container, module) = scan(ModuleMetadata::new::<Root>("Root"), Default::default());
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let first = Arc::new(Barrier::new(2));
    for i in 0..6 {
        add_provider(
            &container,
            &module,
            named_factory(
                &format!("job-{i}"),
                NativeConstructor::sync(vec![], {
                    let active = active.clone();
                    let peak = peak.clone();
                    let started = started.clone();
                    let first = first.clone();
                    move |_| {
                        let n = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(n, Ordering::SeqCst);
                        started.fetch_add(1, Ordering::SeqCst);
                        if i < 2 {
                            first.wait();
                        }
                        if i == 0 {
                            // Job 2 can start only once job 1 has released its permit.
                            let deadline = std::time::Instant::now() + Duration::from_secs(5);
                            while started.load(Ordering::SeqCst) < 3 {
                                assert!(std::time::Instant::now() < deadline);
                                thread::yield_now();
                            }
                        }
                        active.fetch_sub(1, Ordering::SeqCst);
                        if i < 2 {
                            Err(format!("error-{i}"))
                        } else {
                            Ok(Arc::new(i))
                        }
                    }
                }),
            ),
        );
    }
    let error = block_on(loader(&container, 2).createInstancesOfDependencies(Some(vec![module])))
        .unwrap_err();
    assert_eq!(error, "error-1");
    assert_eq!(peak.load(Ordering::SeqCst), 2);
    assert_eq!(started.load(Ordering::SeqCst), 6);
    assert_eq!(active.load(Ordering::SeqCst), 0);
}
#[test]
fn loader_cancel_drops_pending_async_factory_and_does_not_start_later_jobs() {
    struct DropNotice(Option<std::sync::mpsc::Sender<()>>);
    impl Drop for DropNotice {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    let (container, module) = scan(ModuleMetadata::new::<Root>("Root"), Default::default());
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (drop_tx, drop_rx) = std::sync::mpsc::channel();
    let later = Arc::new(AtomicUsize::new(0));
    add_provider(
        &container,
        &module,
        named_factory(
            "pending",
            NativeConstructor {
                dependencies: vec![],
                properties: vec![],
                factory: Arc::new(move |_| {
                    let guard = DropNotice(Some(drop_tx.clone()));
                    let _ = started_tx.send(());
                    Box::pin(async move {
                        let _guard = guard;
                        std::future::pending::<Result<Instance, String>>().await
                    })
                }),
            },
        ),
    );
    add_provider(
        &container,
        &module,
        named_factory(
            "later",
            NativeConstructor::sync(vec![], {
                let later = later.clone();
                move |_| {
                    later.fetch_add(1, Ordering::SeqCst);
                    Ok(Arc::new(1usize))
                }
            }),
        ),
    );
    let loader = loader(&container, 1);
    let mut future = Box::pin(loader.createInstancesOfDependencies(Some(vec![module.clone()])));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(future);
    drop_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let w = module
        .getProviderByKey(&InjectionToken::named("pending"))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while w
        .getInstanceByContextId(&STATIC_CONTEXT, None)
        .lock()
        .unwrap()
        .isPending
    {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    assert_eq!(later.load(Ordering::SeqCst), 0);
}
#[test]
fn loader_reports_panics_and_skips_later_phases() {
    let (container, module) = scan(
        ModuleMetadata::new::<Root>("Root"),
        ContextOptions {
            snapshot: true,
            ..Default::default()
        },
    );
    add_provider(
        &container,
        &module,
        named_factory(
            "panic",
            NativeConstructor::sync(vec![], |_| panic!("user factory panic")),
        ),
    );
    let later = Arc::new(AtomicBool::new(false));
    container
        .addController(
            class::<ControllerA>(
                Scope::DEFAULT,
                NativeConstructor::sync(vec![], {
                    let later = later.clone();
                    move |_| {
                        later.store(true, Ordering::Release);
                        Ok(Arc::new(ControllerA))
                    }
                }),
            ),
            &module.token(),
        )
        .unwrap();
    let error = block_on(loader(&container, 2).createInstancesOfDependencies(None)).unwrap_err();
    assert!(error.contains("panic"));
    assert!(!later.load(Ordering::Acquire));
    assert_eq!(
        container.serializedGraph().toJSON().status,
        SerializedGraphStatus::Partial
    );
}
#[test]
fn loader_snapshot_disabled_and_scope_preview_gates() {
    let (container, module) = scan(
        ModuleMetadata::new::<Root>("Root"),
        ContextOptions {
            preview: true,
            ..Default::default()
        },
    );
    let calls = Arc::new(AtomicUsize::new(0));
    for (name, scope) in [
        ("singleton", Scope::DEFAULT),
        ("request", Scope::REQUEST),
        ("transient", Scope::TRANSIENT),
    ] {
        let mut p = named_factory(
            name,
            NativeConstructor::sync(vec![], {
                let calls = calls.clone();
                move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Arc::new(1usize))
                }
            }),
        );
        p.registration.scope = scope;
        add_provider(&container, &module, p);
    }
    block_on(loader(&container, 2).createInstancesOfDependencies(Some(vec![module.clone()])))
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    module.set_initOnPreview(true);
    block_on(loader(&container, 2).createInstancesOfDependencies(Some(vec![module]))).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(container.serializedGraph().toJSON().nodes.is_empty());
}
#[test]
fn loader_live_discovery_uses_factory_value_and_excludes_aliases_and_removed_modules() {
    use crate::discovery::discoverable_meta_host_collection::DiscoverableMetaHostCollection as Collection;
    use std::any::TypeId;
    struct Discoverable;
    let (container, module) = scan(ModuleMetadata::new::<Root>("Root"), Default::default());
    let token = InjectionToken::named("factory-discoverable");
    add_provider(
        &container,
        &module,
        named_factory(
            "factory-discoverable",
            NativeConstructor::sync(vec![], |_| Ok(Arc::new(Discoverable))),
        ),
    );
    add_provider(
        &container,
        &module,
        NativeProvider::new(ProviderRegistration::custom(
            InjectionToken::named("alias"),
            "alias",
            Provider::Existing(token.clone()),
        )),
    );
    let key = "CP30-loader-live-discovery";
    Collection::addClassMetaHostLink(TypeId::of::<Discoverable>(), key);
    assert!(Collection::getProvidersByMetaKey(&container.getModules(), key).is_empty());
    block_on(loader(&container, 2).createInstancesOfDependencies(None)).unwrap();
    let found = Collection::getProvidersByMetaKey(&container.getModules(), key);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].token, token);
    container.removeModules(&[module]);
    assert!(Collection::getProvidersByMetaKey(&container.getModules(), key).is_empty());
}
#[test]
fn loader_rejects_mismatched_container() {
    let (container, module) = scan(ModuleMetadata::new::<Root>("Root"), Default::default());
    let other = Arc::new(NestContainer::default());
    assert!(
        block_on(
            InstanceLoader::new(container, Injector::new(other), 2)
                .createInstancesOfDependencies(Some(vec![module]))
        )
        .unwrap_err()
        .contains("another container")
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loader_tokio_keeps_reactor_and_bounds_tasks() {
    let (container, module) = scan(ModuleMetadata::new::<Root>("Root"), Default::default());
    let count = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    for i in 0..8 {
        add_provider(
            &container,
            &module,
            named_factory(
                &format!("tokio-{i}"),
                NativeConstructor {
                    dependencies: vec![],
                    properties: vec![],
                    factory: Arc::new({
                        let count = count.clone();
                        let active = active.clone();
                        let peak = peak.clone();
                        move |_| {
                            let count = count.clone();
                            let active = active.clone();
                            let peak = peak.clone();
                            Box::pin(async move {
                                let n = active.fetch_add(1, Ordering::SeqCst) + 1;
                                peak.fetch_max(n, Ordering::SeqCst);
                                tokio::time::sleep(Duration::from_millis(10)).await;
                                active.fetch_sub(1, Ordering::SeqCst);
                                count.fetch_add(1, Ordering::SeqCst);
                                Ok(Arc::new(i) as Instance)
                            })
                        }
                    }),
                },
            ),
        );
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        loader(&container, 2).createInstancesOfDependencies(None),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 8);
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}
