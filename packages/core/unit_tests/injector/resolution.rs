use crate::injector::{
    container::NestContainer,
    injector::Injector,
    instance_loader::InstanceLoader,
    instance_wrapper::*,
    module::ProviderRegistration,
    module_ref::{ModuleRef, ModuleRefGetOrResolveOpts},
};
use crate::interfaces::module_definition_interface::{
    ModuleDefinition, ModuleMetadata, NativeProvider,
};
use crate::scanner::DependenciesScanner;
use crate::unit_tests::support::executor::block_on;
use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

fn token(name: &str) -> InjectionToken {
    InjectionToken::named(name)
}
fn factory<F>(name: &str, scope: Scope, dependencies: Vec<DependencySpec>, f: F) -> NativeProvider
where
    F: Fn(Vec<Option<Instance>>) -> Result<Instance, String> + Send + Sync + 'static,
{
    let mut registration = ProviderRegistration::custom(
        token(name),
        name,
        Provider::Factory {
            inject: dependencies.iter().map(|d| d.token.clone()).collect(),
        },
    );
    registration.scope = scope;
    NativeProvider::new(registration).with_constructor(NativeConstructor::sync(dependencies, f))
}
fn dep(name: &str) -> DependencySpec {
    DependencySpec::required(token(name))
}
fn alias(name: &str, target: &str) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::custom(
        token(name),
        name,
        Provider::Existing(token(target)),
    ))
}
fn number(value: Option<Instance>) -> usize {
    *value.unwrap().downcast::<usize>().unwrap()
}
#[derive(Default)]
struct Root;
#[derive(Default)]
struct Child;
#[derive(Default)]
struct Middle;
fn build(metadata: ModuleMetadata) -> Result<(Arc<NestContainer>, ModuleRef), String> {
    let container = Arc::new(NestContainer::default());
    let scanner = DependenciesScanner::new(container.clone());
    let root = block_on(scanner.scan(&ModuleDefinition::static_module(metadata), &[]))?;
    let loader = InstanceLoader::new(container.clone(), Injector::new(container.clone()), 4);
    block_on(loader.createInstancesOfDependencies(None))?;
    Ok((container.clone(), ModuleRef::new(&container, &root)))
}
#[test]
fn native_constructor_imports_exports_alias_and_optional() {
    let mut child = ModuleMetadata::new::<Child>("Child");
    child.providers = vec![NativeProvider::value(
        token("config"),
        "config",
        Arc::new(41usize),
    )];
    child.exports = vec![token("config")];
    let mut middle = ModuleMetadata::new::<Middle>("Middle");
    middle.imports = vec![ModuleDefinition::static_module(child)];
    middle.exports = vec![InjectionToken::of::<Child>()];
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports = vec![ModuleDefinition::static_module(middle)];
    root.providers = vec![
        factory(
            "service",
            Scope::DEFAULT,
            vec![dep("config"), DependencySpec::optional(token("missing"))],
            |args| {
                assert!(args[1].is_none());
                Ok(Arc::new(number(args[0].clone()) + 1))
            },
        ),
        alias("alias", "service"),
    ];
    let (_container, module) = build(root).unwrap();
    let a = module
        .get(&token("service"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    let b = module
        .get(&token("alias"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(*a.downcast::<usize>().unwrap(), 42);
    assert!(module.get(&token("config"), Default::default()).is_err());
    assert_eq!(
        *module
            .get(
                &token("config"),
                ModuleRefGetOrResolveOpts {
                    strict: false,
                    each: false
                }
            )
            .unwrap()
            .one()
            .unwrap()
            .downcast::<usize>()
            .unwrap(),
        41
    );
}
#[test]
fn request_scope_bubbles_and_request_provider_is_registered() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![
        factory("request", Scope::DEFAULT, vec![dep("REQUEST")], |args| {
            Ok(args[0].clone().unwrap())
        }),
        alias("alias", "request"),
    ];
    let (_container, module) = build(root).unwrap();
    assert!(module.get(&token("request"), Default::default()).is_err());
    assert_eq!(module.introspect(&token("alias")).unwrap(), Scope::REQUEST);
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    module
        .registerRequestByContextId(Arc::new(1usize), &c1)
        .unwrap();
    module
        .registerRequestByContextId(Arc::new(2usize), &c2)
        .unwrap();
    let resolve = |name: &str, c: ContextId| {
        block_on(module.resolve(&token(name), Some(c), Default::default()))
            .unwrap()
            .one()
            .unwrap()
    };
    let a = resolve("request", c1.clone());
    let b = resolve("alias", c1);
    let c = resolve("request", c2);
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(*a.downcast::<usize>().unwrap(), 1);
    assert_eq!(*c.downcast::<usize>().unwrap(), 2);
}
#[test]
fn multiple_thread_single_flight_and_independent_workers() {
    let executions = Arc::new(AtomicUsize::new(0));
    let count = executions.clone();
    let rendezvous = Arc::new(Barrier::new(2));
    let ids = Arc::new(Mutex::new(Vec::new()));
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("shared", Scope::DEFAULT, vec![], move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(20));
            Ok(Arc::new(7usize))
        }));
    for name in ["a", "b"] {
        let rendezvous = rendezvous.clone();
        let ids = ids.clone();
        root.providers.push(factory(
            name,
            Scope::DEFAULT,
            vec![dep("shared")],
            move |args| {
                ids.lock().unwrap().push(thread::current().id());
                rendezvous.wait();
                Ok(args[0].clone().unwrap())
            },
        ));
    }
    let (_container, module) = build(root).unwrap();
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let ids = ids.lock().unwrap();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    let a = module
        .get(&token("a"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    let b = module
        .get(&token("b"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    assert!(Arc::ptr_eq(&a, &b));
}
#[test]
fn concurrent_request_resolution_one_instance_per_context() {
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("r", Scope::REQUEST, vec![], move |_| {
            n.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(10));
            Ok(Arc::new(123usize))
        }));
    let (_container, module) = build(root).unwrap();
    let context = ContextId::new();
    thread::scope(|scope| {
        let handles = (0..16)
            .map(|_| {
                scope.spawn(|| {
                    block_on(module.resolve(&token("r"), Some(context.clone()), Default::default()))
                        .unwrap()
                        .one()
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let first = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>();
        assert!(first.iter().all(|a| Arc::ptr_eq(a, &first[0])));
    });
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
#[test]
fn transient_isolated_by_consumer() {
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("t", Scope::TRANSIENT, vec![], move |_| {
            Ok(Arc::new(n.fetch_add(1, Ordering::SeqCst)))
        }));
    for name in ["a", "b"] {
        root.providers.push(factory(
            name,
            Scope::DEFAULT,
            vec![dep("t"), dep("t")],
            |args| {
                assert!(Arc::ptr_eq(
                    args[0].as_ref().unwrap(),
                    args[1].as_ref().unwrap()
                ));
                Ok(args[0].clone().unwrap())
            },
        ));
    }
    let (_container, module) = build(root).unwrap();
    let a = module
        .get(&token("a"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    let b = module
        .get(&token("b"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    assert!(!Arc::ptr_eq(&a, &b));
    assert_eq!(count.load(Ordering::SeqCst), 2);
}
#[test]
fn cycles_and_missing_dependencies_fail_before_constructors() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("a", Scope::DEFAULT, vec![dep("b")], |_| {
            panic!("must not construct cycle")
        }));
    root.providers
        .push(factory("b", Scope::DEFAULT, vec![dep("a")], |_| {
            panic!("must not construct cycle")
        }));
    assert!(build(root).err().unwrap().contains("circular"));
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("a", Scope::DEFAULT, vec![dep("secret")], |_| {
            panic!("must not construct missing dependency")
        }));
    assert!(build(root).err().unwrap().contains("secret"));
}
#[test]
fn properties_and_async_factories() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers.push(NativeProvider::value(
        token("value"),
        "value",
        Arc::new(6usize),
    ));
    let mut provider = factory("p", Scope::DEFAULT, vec![], |_| {
        Ok(Arc::new(Mutex::new(0usize)))
    });
    let constructor = provider.constructor.as_mut().unwrap();
    constructor.factory =
        Arc::new(|_| Box::pin(async { Ok(Arc::new(Mutex::new(0usize)) as Instance) }));
    constructor.properties.push(PropertyDependencySpec {
        key: "value".into(),
        dependency: dep("value"),
        setter: Arc::new(|instance, value| {
            *instance
                .clone()
                .downcast::<Mutex<usize>>()
                .unwrap()
                .lock()
                .unwrap() = number(value);
            Ok(())
        }),
    });
    root.providers.push(provider);
    let (_container, module) = build(root).unwrap();
    let p = module
        .get(&token("p"), Default::default())
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Mutex<usize>>()
        .unwrap();
    assert_eq!(*p.lock().unwrap(), 6);
}
#[test]
fn failed_request_factory_can_retry() {
    let count = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("flaky", Scope::REQUEST, vec![], move |_| {
            if n.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("failed".into())
            } else {
                Ok(Arc::new(2usize))
            }
        }));
    let (_container, module) = build(root).unwrap();
    let c = ContextId::new();
    assert!(
        block_on(module.resolve(&token("flaky"), Some(c.clone()), Default::default())).is_err()
    );
    assert!(block_on(module.resolve(&token("flaky"), Some(c), Default::default())).is_ok());
}

#[test]
fn missing_dependency_diagnostic_reports_constructor_index_and_token() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![
        NativeProvider::value(token("present"), "present", Arc::new(1usize)),
        factory(
            "needs-missing",
            Scope::DEFAULT,
            vec![dep("present"), dep("absent")],
            |_| panic!("factory must not be executed"),
        ),
    ];
    let err = build(root).err().unwrap();
    assert!(err.contains("needs-missing (present, ?)"));
    assert!(err.contains("\"absent\" at index [1]"));
    assert!(err.contains("Root module"));
}
#[test]
fn durable_scope_shares_parent_context_but_transient_is_not_shared() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    let mut provider = factory("durable", Scope::REQUEST, vec![], |_| Ok(Arc::new(7usize)));
    provider.registration.durable = Some(true);
    let mut transient = factory("transient", Scope::TRANSIENT, vec![dep("durable")], |_| {
        Ok(Arc::new(8usize))
    });
    transient.registration.durable = Some(true);
    root.providers = vec![provider, transient];
    let (_container, module) = build(root).unwrap();
    let parent = ContextId::new();
    let a = ContextId::new();
    let b = ContextId::new();
    for ctx in [&a, &b] {
        let parent = parent.clone();
        ctx.set_parent_resolver(Some(Arc::new(move |_| parent.clone())));
    }
    let resolve = |name, ctx: &ContextId| {
        block_on(module.resolve(&token(name), Some(ctx.clone()), Default::default()))
            .unwrap()
            .one()
            .unwrap()
    };
    let x = resolve("durable", &a);
    let y = resolve("durable", &b);
    assert!(Arc::ptr_eq(&x, &y));
    let x = resolve("transient", &a);
    let y = resolve("transient", &b);
    assert!(!Arc::ptr_eq(&x, &y));
}

#[test]
fn nested_transients_are_isolated_by_entire_consumer_chain() {
    let n = Arc::new(AtomicUsize::new(0));
    let count = n.clone();
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![
        factory("leaf", Scope::TRANSIENT, vec![], move |_| {
            Ok(Arc::new(count.fetch_add(1, Ordering::SeqCst)))
        }),
        factory("middle", Scope::TRANSIENT, vec![dep("leaf")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    ];
    for (name, scope) in [
        ("a", Scope::DEFAULT),
        ("b", Scope::DEFAULT),
        ("c", Scope::REQUEST),
        ("d", Scope::REQUEST),
    ] {
        root.providers.push(factory(
            name,
            scope,
            vec![dep("middle"), dep("middle")],
            |args| {
                assert!(Arc::ptr_eq(
                    args[0].as_ref().unwrap(),
                    args[1].as_ref().unwrap()
                ));
                Ok(args[0].clone().unwrap())
            },
        ));
    }
    let (_container, m) = build(root).unwrap();
    let a = m
        .get(&token("a"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    let b = m
        .get(&token("b"), Default::default())
        .unwrap()
        .one()
        .unwrap();
    assert!(!Arc::ptr_eq(&a, &b));
    let ctx = ContextId::new();
    let c = block_on(m.resolve(&token("c"), Some(ctx.clone()), Default::default()))
        .unwrap()
        .one()
        .unwrap();
    let d = block_on(m.resolve(&token("d"), Some(ctx.clone()), Default::default()))
        .unwrap()
        .one()
        .unwrap();
    assert!(!Arc::ptr_eq(&c, &d));
    let c_again = block_on(m.resolve(&token("c"), Some(ctx), Default::default()))
        .unwrap()
        .one()
        .unwrap();
    assert!(Arc::ptr_eq(&c, &c_again));
    assert_eq!(n.load(Ordering::SeqCst), 4);
}

#[test]
fn durable_context_injects_strategy_payload_not_first_request() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    let mut durable = factory("durable", Scope::REQUEST, vec![dep("REQUEST")], |args| {
        Ok(args[0].clone().unwrap())
    });
    durable.registration.durable = Some(true);
    root.providers = vec![
        durable,
        factory("ordinary", Scope::REQUEST, vec![dep("REQUEST")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    ];
    let (_container, m) = build(root).unwrap();
    let parent = ContextId::new();
    for actual in [1usize, 2] {
        let ctx = ContextId::new();
        ctx.set_payload(Some(Arc::new(42usize)));
        let parent = parent.clone();
        ctx.set_parent_resolver(Some(Arc::new(move |host| {
            assert!(host.isTreeDurable);
            parent.clone()
        })));
        m.registerRequestByContextId(Arc::new(actual), &ctx)
            .unwrap();
        let resolve = |name| {
            block_on(m.resolve(&token(name), Some(ctx.clone()), Default::default()))
                .unwrap()
                .one()
                .unwrap()
                .downcast::<usize>()
                .unwrap()
        };
        assert_eq!(*resolve("durable"), 42);
        assert_eq!(*resolve("ordinary"), actual);
    }
}

#[test]
fn optional_transient_failure_is_tolerated_only_at_static_bootstrap() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![
        factory("broken", Scope::TRANSIENT, vec![], |_| {
            Err("factory failed".into())
        }),
        factory(
            "boot",
            Scope::DEFAULT,
            vec![DependencySpec::optional(token("broken"))],
            |args| {
                assert!(args[0].is_none());
                Ok(Arc::new(1usize))
            },
        ),
        factory(
            "request",
            Scope::REQUEST,
            vec![DependencySpec::optional(token("broken"))],
            |_| panic!("request consumer must not run after found provider failure"),
        ),
    ];
    let (_container, m) = build(root).unwrap();
    assert!(m.get(&token("boot"), Default::default()).is_ok());
    let error = block_on(m.resolve(
        &token("request"),
        Some(ContextId::new()),
        Default::default(),
    ))
    .err()
    .unwrap();
    assert!(error.contains("factory failed"));
}

#[test]
fn module_ref_create_cancellation_detaches_transient_dependencies() {
    use std::{
        future::{Future, pending},
        task::{Context, Waker},
    };
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![factory("transient", Scope::TRANSIENT, vec![], |_| {
        Ok(Arc::new(1usize))
    })];
    let (container, m) = build(root).unwrap();
    let wrapper = container
        .getModules()
        .values()
        .iter()
        .find_map(|module| module.getProviderByKey(&token("transient")))
        .unwrap();
    struct Temporary;
    let mut temporary = NativeProvider::new(ProviderRegistration::class::<Temporary>(
        "Temporary",
        Scope::DEFAULT,
        None,
    ))
    .with_constructor(NativeConstructor::sync(
        vec![dep("transient")],
        |_| unreachable!(),
    ));
    temporary.constructor.as_mut().unwrap().factory =
        Arc::new(|_| Box::pin(pending::<Result<Instance, String>>()));
    let mut creation = Box::pin(m.create(temporary, None));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(creation.as_mut().poll(&mut cx).is_pending());
    assert_eq!(wrapper.getStaticTransientInstances().len(), 1);
    drop(creation);
    assert!(wrapper.getStaticTransientInstances().is_empty());
    assert!(wrapper.getDependents().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_request_dependencies_and_properties_are_polled_concurrently() {
    let ctor_gate = Arc::new(tokio::sync::Barrier::new(2));
    let prop_gate = Arc::new(tokio::sync::Barrier::new(2));
    let mut root = ModuleMetadata::new::<Root>("Root");
    for (name, value, gate) in [
        ("a", 1usize, ctor_gate.clone()),
        ("b", 2, ctor_gate),
        ("c", 3, prop_gate.clone()),
        ("d", 4, prop_gate),
    ] {
        let mut p = factory(name, Scope::REQUEST, vec![], |_| unreachable!());
        p.constructor.as_mut().unwrap().factory = Arc::new(move |_| {
            let gate = gate.clone();
            Box::pin(async move {
                gate.wait().await;
                Ok(Arc::new(value) as Instance)
            })
        });
        root.providers.push(p);
    }
    let mut consumer = factory(
        "consumer",
        Scope::REQUEST,
        vec![dep("a"), dep("b")],
        |args| {
            Ok(Arc::new(Mutex::new(vec![
                number(args[0].clone()),
                number(args[1].clone()),
            ])))
        },
    );
    for name in ["c", "d"] {
        consumer
            .constructor
            .as_mut()
            .unwrap()
            .properties
            .push(PropertyDependencySpec {
                key: name.into(),
                dependency: dep(name),
                setter: Arc::new(|instance, arg| {
                    instance
                        .downcast_ref::<Mutex<Vec<usize>>>()
                        .unwrap()
                        .lock()
                        .unwrap()
                        .push(number(arg));
                    Ok(())
                }),
            });
    }
    root.providers.push(consumer);
    let app = crate::NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        Default::default(),
    )
    .await
    .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        app.resolve(&token("consumer"), Some(ContextId::new()), None),
    )
    .await
    .expect("dependency futures must make concurrent progress")
    .unwrap()
    .one()
    .unwrap();
    assert_eq!(
        *result
            .downcast::<Mutex<Vec<usize>>>()
            .unwrap()
            .lock()
            .unwrap(),
        vec![1, 2, 3, 4]
    );
    app.close(None).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolve_each_concurrently_preserves_module_registration_order() {
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let make = |name, value, gate: Arc<tokio::sync::Barrier>| {
        let mut p = factory(name, Scope::REQUEST, vec![], |_| unreachable!());
        p.constructor.as_mut().unwrap().factory = Arc::new(move |_| {
            let gate = gate.clone();
            Box::pin(async move {
                gate.wait().await;
                Ok(Arc::new(value) as Instance)
            })
        });
        p
    };
    let mut child = ModuleMetadata::new::<Child>("Child");
    child.providers = vec![make("shared", 2usize, gate.clone())];
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![make("shared", 1usize, gate)];
    root.imports = vec![ModuleDefinition::static_module(child)];
    let app = crate::NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        Default::default(),
    )
    .await
    .unwrap();
    let options = ModuleRefGetOrResolveOpts {
        strict: false,
        each: true,
    };
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        app.resolve(&token("shared"), Some(ContextId::new()), Some(options)),
    )
    .await
    .expect("each resolution must make concurrent progress")
    .unwrap()
    .each();
    let values = result
        .into_iter()
        .map(|v| *v.downcast::<usize>().unwrap())
        .collect::<Vec<_>>();
    let expected = app
        .container()
        .getModules()
        .values()
        .iter()
        .filter_map(|m| match m.name() {
            "Root" => Some(1usize),
            "Child" => Some(2usize),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(values, expected);
    app.close(None).await.unwrap();
}

#[test]
fn instrumented_providers_across_factory_module_ref_and_contexts() {
    use crate::injector::container::ContextOptions;
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let options = ContextOptions::default().withInstanceDecorator(Arc::new(move |instance| {
        if let Some(value) = instance.downcast_ref::<usize>() {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(value + 100) as Instance)
        } else {
            Ok(instance)
        }
    }));
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![
        factory("single", Scope::DEFAULT, vec![], |_| Ok(Arc::new(1usize))),
        factory("request", Scope::REQUEST, vec![], |_| Ok(Arc::new(2usize))),
        factory("transient", Scope::TRANSIENT, vec![], |_| {
            Ok(Arc::new(3usize))
        }),
        NativeProvider::value(token("plain-value"), "plain-value", Arc::new(4usize)),
        alias("alias-single", "single"),
    ];
    let app = block_on(crate::NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        crate::NestFactoryOptions {
            context: options,
            workers: 4,
            ..Default::default()
        },
    ))
    .unwrap();
    let container = app.container();
    let root = container.getModuleByKey(&app.selectedModuleKey()).unwrap();
    let module = ModuleRef::new(container, &root);
    let ctx = ContextId::new();
    let get = |name: &str| {
        module
            .get(&token(name), Default::default())
            .unwrap()
            .one()
            .unwrap()
    };
    assert_eq!(*get("single").downcast::<usize>().unwrap(), 101);
    assert_eq!(*get("plain-value").downcast::<usize>().unwrap(), 104);
    assert!(Arc::ptr_eq(&get("single"), &get("alias-single")));
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let request = block_on(app.resolve(&token("request"), Some(ctx.clone()), None))
        .unwrap()
        .one()
        .unwrap();
    assert_eq!(*request.downcast::<usize>().unwrap(), 102);
    // Several independently-created Injectors must share the same options.
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let result = block_on(module.resolve(
                    &token("request"),
                    Some(ctx.clone()),
                    Default::default(),
                ))
                .unwrap()
                .one()
                .unwrap();
                assert_eq!(*result.downcast::<usize>().unwrap(), 102);
            });
        }
    });
    assert_eq!(count.load(Ordering::SeqCst), 3);
    let transient = block_on(app.resolve(&token("transient"), Some(ctx), None))
        .unwrap()
        .one()
        .unwrap();
    assert_eq!(*transient.downcast::<usize>().unwrap(), 103);
    let temporary = block_on(
        module.create(
            NativeProvider::new(ProviderRegistration::class::<usize>(
                "temp",
                Scope::DEFAULT,
                None,
            ))
            .with_constructor(NativeConstructor::sync(vec![], |_| Ok(Arc::new(7usize)))),
            None,
        ),
    )
    .unwrap();
    assert_eq!(*temporary.downcast::<usize>().unwrap(), 107);
    assert_eq!(count.load(Ordering::SeqCst), 5);
    assert!(
        root.getProviderByKey(&token("single"))
            .unwrap()
            .initTime()
            .is_some()
    );
    assert!(
        root.getProviderByKey(&token("plain-value"))
            .unwrap()
            .initTime()
            .is_none()
    );
    assert!(
        root.getProviderByKey(&token("request"))
            .unwrap()
            .initTime()
            .is_some()
    );
}

#[test]
fn instrumentation_recovers_from_error_panic_and_wrong_type() {
    use crate::injector::container::ContextOptions;
    for kind in 0..3 {
        let container = Arc::new(NestContainer::new(
            None,
            ContextOptions::default().withInstanceDecorator(Arc::new(move |value| {
                if value.downcast_ref::<usize>().is_none() {
                    return Ok(value);
                }
                match kind {
                    0 => Err("instrumentation failed".into()),
                    1 => panic!("instrumentation panic"),
                    _ => Ok(Arc::new(String::from("wrong type")) as Instance),
                }
            })),
        ));
        let mut root = ModuleMetadata::new::<Root>("Root");
        root.providers = vec![factory("instrumented", Scope::DEFAULT, vec![], |_| {
            Ok(Arc::new(7usize))
        })];
        let scanner = DependenciesScanner::new(container.clone());
        let root = block_on(scanner.scan(&ModuleDefinition::static_module(root), &[])).unwrap();
        let loader = InstanceLoader::new(container.clone(), Injector::new(container.clone()), 4);
        block_on(loader.createInstancesOfDependencies(None)).unwrap();
        let module = ModuleRef::new(&container, &root);
        assert_eq!(
            *module
                .get(&token("instrumented"), Default::default())
                .unwrap()
                .one()
                .unwrap()
                .downcast::<usize>()
                .unwrap(),
            7
        );
    }
}

#[test]
fn successful_construction_releases_prototype_after_host_unlock() {
    use std::sync::Weak;
    struct Probe(Weak<InstanceWrapper>, Arc<AtomicUsize>);
    impl Drop for Probe {
        fn drop(&mut self) {
            if let Some(wrapper) = self.0.upgrade() {
                let host = wrapper
                    .getInstanceByContextId(&crate::injector::constants::STATIC_CONTEXT, None);
                let slot = host.try_lock().expect("prototype dropped under host lock");
                assert!(slot.isResolved);
                assert!(!slot.isPending);
                assert!(slot.instance.as_ref().unwrap().is::<usize>());
                self.1.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let container = Arc::new(NestContainer::default());
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers
        .push(factory("probe", Scope::DEFAULT, vec![], |_| {
            Ok(Arc::new(99usize))
        }));
    let scanner = DependenciesScanner::new(container.clone());
    let module = block_on(scanner.scan(&ModuleDefinition::static_module(root), &[])).unwrap();
    let wrapper = module.getProviderByKey(&token("probe")).unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    wrapper.set_instance(Arc::new(Probe(Arc::downgrade(&wrapper), drops.clone())));
    let injector = Injector::new(container);
    block_on(injector.loadProvider(&wrapper, &module)).unwrap();
    assert_eq!(
        *wrapper.instance().unwrap().downcast::<usize>().unwrap(),
        99
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

// DI-08 focused: invoke the load path directly to exercise the runtime wait
// graph, independently of prepare()'s bootstrap-time graph validation.
fn register_load_fixture(
    module: &Arc<crate::injector::module::Module>,
    mut provider: NativeProvider,
) -> Arc<InstanceWrapper> {
    let key = module.addProvider(provider.registration);
    let wrapper = module.getProviderByKey(&key).unwrap();
    if let Some(constructor) = provider.constructor.take() {
        wrapper.set_native_constructor(constructor);
    }
    wrapper
}

#[test]
fn runtime_cycle_is_detected_even_without_bootstrap_prepare() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let container = Arc::new(NestContainer::default());
    let injector = Injector::new(container);
    let module = Module::new::<Root>("runtime-cycle");
    let a = register_load_fixture(
        &module,
        factory("a", Scope::DEFAULT, vec![dep("b")], |_| {
            panic!("cycle must fail before factory")
        }),
    );
    let b = register_load_fixture(
        &module,
        factory("b", Scope::DEFAULT, vec![dep("a")], |_| {
            panic!("cycle must fail before factory")
        }),
    );
    for _ in 0..16 {
        let gate = Barrier::new(2);
        thread::scope(|s| {
            let handles: Vec<_> = [&a, &b]
                .into_iter()
                .map(|wrapper| {
                    let injector = &injector;
                    let module = &module;
                    let gate = &gate;
                    s.spawn(move || {
                        gate.wait();
                        let result =
                            block_on(injector.loadInstance(wrapper, module, &STATIC_CONTEXT, None));
                        let Err(error) = result else {
                            panic!("cycle must fail")
                        };
                        assert!(error.to_lowercase().contains("circular"));
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
        });
        for wrapper in [&a, &b] {
            let slot = wrapper.getInstanceByContextId(&STATIC_CONTEXT, None);
            let slot = slot.lock().unwrap();
            assert!(!slot.isPending);
            assert!(!slot.isResolved);
            assert!(
                slot.settlementSignal
                    .as_ref()
                    .is_some_and(|s| !s.isCycle("unrelated"))
            );
        }
    }
}

#[test]
fn pending_load_waiters_observe_original_result_and_retry_after_failure() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    for fail in [false, true] {
        let injector = Injector::new(Arc::new(NestContainer::default()));
        let module = Module::new::<Root>("pending");
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let mut p = factory("target", Scope::DEFAULT, vec![], |_| unreachable!());
        p.constructor.as_mut().unwrap().factory = Arc::new({
            let ready = ready.clone();
            let calls = calls.clone();
            move |_| {
                let ready = ready.clone();
                let count = calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(poll_fn(move |_| {
                    if !ready.load(Ordering::SeqCst) {
                        return Poll::Pending;
                    }
                    if fail && count == 0 {
                        Poll::Ready(Err("first load failed".into()))
                    } else {
                        Poll::Ready(Ok(Arc::new(count) as Instance))
                    }
                }))
            }
        });
        let w = register_load_fixture(&module, p);
        let mut owner = Box::pin(injector.loadInstance(&w, &module, &STATIC_CONTEXT, None));
        let mut waiter = Box::pin(injector.loadInstance(&w, &module, &STATIC_CONTEXT, None));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(owner.as_mut().poll(&mut cx).is_pending());
        assert!(waiter.as_mut().poll(&mut cx).is_pending());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        ready.store(true, Ordering::SeqCst);
        let Poll::Ready(first) = owner.as_mut().poll(&mut cx) else {
            panic!("owner pending")
        };
        let Poll::Ready(second) = waiter.as_mut().poll(&mut cx) else {
            panic!("waiter pending")
        };
        if fail {
            assert_eq!(first.err().unwrap(), "first load failed");
            assert_eq!(second.err().unwrap(), "first load failed");
            let retry =
                block_on(injector.loadInstance(&w, &module, &STATIC_CONTEXT, None)).unwrap();
            assert_eq!(*retry.downcast::<usize>().unwrap(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        } else {
            assert!(Arc::ptr_eq(&first.unwrap(), &second.unwrap()));
            let _ = block_on(injector.loadInstance(&w, &module, &STATIC_CONTEXT, None)).unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[test]
fn load_generation_isolation_across_request_contexts() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("request-contexts");
    let gate = Arc::new(Barrier::new(2));
    let count = Arc::new(AtomicUsize::new(0));
    let b = register_load_fixture(
        &module,
        factory("b", Scope::REQUEST, vec![], {
            let gate = gate.clone();
            let count = count.clone();
            move |_| {
                gate.wait();
                Ok(Arc::new(count.fetch_add(1, Ordering::SeqCst)))
            }
        }),
    );
    let a = register_load_fixture(
        &module,
        factory("a", Scope::REQUEST, vec![dep("b")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    a.addCtorMetadata(0, b.clone());
    let contexts = [ContextId::new(), ContextId::new()];
    let instances = thread::scope(|s| {
        let handles: Vec<_> = contexts
            .iter()
            .map(|context| {
                let injector = &injector;
                let a = &a;
                let module = &module;
                s.spawn(move || block_on(injector.loadInstance(a, module, context, None)).unwrap())
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert!(!Arc::ptr_eq(&instances[0], &instances[1]));
    for (context, instance) in contexts.iter().zip(&instances) {
        assert!(Arc::ptr_eq(
            &block_on(injector.loadInstance(&a, &module, context, None)).unwrap(),
            instance
        ));
    }
}

#[test]
fn import_lookup_uses_module_identity_and_first_export_not_resolution_status() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let root = Module::new::<Root>("root");
    let a = Module::new::<Child>("first");
    let b = Module::new::<Middle>("second");
    let empty = Module::new::<u8>("empty");
    assert!(
        injector
            .lookupComponentInParentModules(&root, &token("svc"))
            .is_none()
    );
    root.addImport(empty.clone());
    assert!(
        injector
            .lookupComponentInParentModules(&root, &token("svc"))
            .is_none()
    );
    let w_a = register_load_fixture(
        &a,
        factory("svc", Scope::DEFAULT, vec![], |_| Ok(Arc::new(1usize))),
    );
    b.addProvider(ProviderRegistration::custom(
        token("svc"),
        "svc",
        Provider::Value(Arc::new(2usize)),
    ));
    a.addExportedProviderOrModule(&token("svc")).unwrap();
    b.addExportedProviderOrModule(&token("svc")).unwrap();
    root.addImport(a.clone());
    root.addImport(b.clone());
    assert!(
        !w_a.getInstanceByContextId(&crate::injector::constants::STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
    assert!(Arc::ptr_eq(
        &injector
            .lookupComponentInParentModules(&root, &token("svc"))
            .unwrap()
            .1,
        &w_a
    ));
    block_on(injector.loadProvider(&w_a, &a)).unwrap();
    assert!(Arc::ptr_eq(
        &injector
            .lookupComponentInParentModules(&root, &token("svc"))
            .unwrap()
            .1,
        &w_a
    ));
}

#[test]
fn nested_import_lookup_requires_reexport_and_handles_deep_cycles() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let root = Module::new::<Root>("root");
    let parent = Module::new::<Child>("parent");
    let leaf = Module::new::<Middle>("leaf");
    leaf.addProvider(ProviderRegistration::custom(
        token("svc"),
        "svc",
        Provider::Value(Arc::new(9usize)),
    ));
    leaf.addExportedProviderOrModule(&token("svc")).unwrap();
    root.addImport(parent.clone());
    parent.addImport(leaf.clone());
    assert!(
        injector
            .lookupComponentInParentModules(&root, &token("svc"))
            .is_none()
    );
    parent.addExportedProviderOrModule(leaf.metatype()).unwrap();
    let result = injector
        .lookupComponentInParentModules(&root, &token("svc"))
        .unwrap();
    assert!(Arc::ptr_eq(&result.0, &leaf));
    let w = register_load_fixture(
        &root,
        factory("consumer", Scope::DEFAULT, vec![dep("svc")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    injector.prepare(&root, &w).unwrap();
    assert!(Arc::ptr_eq(
        w.getCtorMetadata()[0].as_ref().unwrap(),
        &result.1
    ));
    thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(|| {
            let injector = Injector::new(Arc::new(NestContainer::default()));
            let nodes: Vec<_> = (0..4096)
                .map(|i| Module::new::<u8>(format!("m{i}")))
                .collect();
            for pair in nodes.windows(2) {
                pair[0].addImport(pair[1].clone());
                pair[0]
                    .addExportedProviderOrModule(pair[1].metatype())
                    .unwrap();
            }
            let last = nodes.last().unwrap();
            last.addImport(nodes[0].clone());
            last.addExportedProviderOrModule(nodes[0].metatype())
                .unwrap();
            last.addProvider(ProviderRegistration::custom(
                token("svc"),
                "svc",
                Provider::Value(Arc::new(4usize)),
            ));
            last.addExportedProviderOrModule(&token("svc")).unwrap();
            assert!(Arc::ptr_eq(
                &injector
                    .lookupComponentInParentModules(&nodes[0], &token("svc"))
                    .unwrap()
                    .0,
                last
            ));
            assert!(
                injector
                    .lookupComponentInParentModules(&nodes[0], &token("missing"))
                    .is_none()
            );
        })
        .unwrap()
        .join()
        .unwrap();
}

// DI-08: metadata lookup is independent of construction; aliases are resolved
// to their actual owner unless the consumer itself is an alias.
#[test]
fn component_lookup_records_canonical_alias_targets() {
    use crate::injector::{injector::InjectorDependencyContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("lookup");
    let target = register_load_fixture(
        &module,
        factory("target", Scope::DEFAULT, vec![], |_| {
            panic!("metadata lookup must not construct a provider")
        }),
    );
    let consumer = register_load_fixture(
        &module,
        factory("consumer", Scope::DEFAULT, vec![], |_| unreachable!()),
    );
    let first = register_load_fixture(&module, alias("first", "target"));
    let second = register_load_fixture(&module, alias("second", "first"));
    let constructor = InjectorDependencyContext {
        index: Some(0),
        ..Default::default()
    };
    let property = InjectorDependencyContext {
        key: Some("field".into()),
        ..Default::default()
    };
    for name in ["target", "first"] {
        let (owner, found) = injector
            .resolveComponentWrapper(&module, &consumer, &dep(name), &constructor)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&owner, &module));
        assert!(Arc::ptr_eq(&found, &target));
        assert!(Arc::ptr_eq(
            consumer.getCtorMetadata()[0].as_ref().unwrap(),
            &target
        ));
    }
    let (_, found) = injector
        .resolveComponentWrapper(&module, &consumer, &dep("second"), &property)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&found, &target));
    let props = consumer.getPropertiesMetadata();
    assert_eq!(props[0].key, "field");
    assert!(Arc::ptr_eq(&props[0].wrapper, &target));
    let (_, found) = injector
        .resolveComponentWrapper(&module, &second, &dep("first"), &constructor)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&found, &first));
    assert!(Arc::ptr_eq(
        second.getCtorMetadata()[0].as_ref().unwrap(),
        &first
    ));
    assert!(target.instance().is_none());
}

#[test]
fn imported_alias_lookup_and_metadata_follow_provider_override() {
    use crate::injector::{injector::InjectorDependencyContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("importer");
    let imported = Module::new::<Child>("exporter");
    let target = register_load_fixture(
        &imported,
        NativeProvider::value(token("target"), "target", Arc::new(13usize)),
    );
    let exported = register_load_fixture(&imported, alias("alias", "target"));
    imported
        .addExportedProviderOrModule(&token("alias"))
        .unwrap();
    module.addImport(imported.clone());
    let consumer = register_load_fixture(
        &module,
        factory("consumer", Scope::DEFAULT, vec![dep("alias")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let ctx = InjectorDependencyContext {
        index: Some(0),
        ..Default::default()
    };
    let (owner, found) = injector
        .resolveComponentWrapper(&module, &consumer, &dep("alias"), &ctx)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&owner, &imported));
    assert!(Arc::ptr_eq(&found, &target));
    assert!(Arc::ptr_eq(
        consumer.getCtorMetadata()[0].as_ref().unwrap(),
        &target
    ));
    assert!(imported.replace(&token("alias"), Provider::Value(Arc::new(29usize)), true));
    let (_, found) = injector
        .resolveComponentWrapper(&module, &consumer, &dep("alias"), &ctx)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&found, &exported));
    assert!(!found.isAlias());
    assert!(Arc::ptr_eq(
        consumer.getCtorMetadata()[0].as_ref().unwrap(),
        &exported
    ));
    assert!(
        !target
            .getDependents()
            .iter()
            .any(|w| Arc::ptr_eq(w, &consumer))
    );
    block_on(injector.loadProvider(&consumer, &module)).unwrap();
    assert_eq!(number(consumer.instance()), 29);
}

#[test]
fn alias_cycles_are_visible_to_metadata_but_rejected_by_loading() {
    use crate::injector::{
        constants::STATIC_CONTEXT, injector::InjectorDependencyContext, module::Module,
    };
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("cycle");
    let a = register_load_fixture(&module, alias("a", "b"));
    register_load_fixture(&module, alias("b", "a"));
    let consumer = register_load_fixture(
        &module,
        factory("consumer", Scope::DEFAULT, vec![dep("a")], |_| {
            panic!("must not construct")
        }),
    );
    let (_, found) = injector
        .resolveComponentWrapper(
            &module,
            &consumer,
            &dep("a"),
            &InjectorDependencyContext {
                index: Some(0),
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&found, &a));
    assert!(Arc::ptr_eq(
        consumer.getCtorMetadata()[0].as_ref().unwrap(),
        &a
    ));
    assert!(
        injector
            .prepare(&module, &consumer)
            .unwrap_err()
            .contains("circular")
    );
    assert!(
        block_on(injector.loadInstance(&a, &module, &STATIC_CONTEXT, None))
            .err()
            .unwrap()
            .contains("cyclic")
    );
}

#[test]
fn lookup_private_import_missing_and_self_dependency_diagnostics() {
    use crate::injector::{injector::InjectorDependencyContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("consumer");
    let private = Module::new::<Child>("private");
    let visible = register_load_fixture(
        &private,
        NativeProvider::value(token("value"), "value", Arc::new(8usize)),
    );
    module.addImport(private.clone());
    let consumer = register_load_fixture(
        &module,
        factory(
            "consumer",
            Scope::DEFAULT,
            vec![dep("value")],
            |_| unreachable!(),
        ),
    );
    let ctx = InjectorDependencyContext {
        index: Some(0),
        ..Default::default()
    };
    assert!(injector.lookupComponent(&module, &token("value")).is_none());
    let Err(error) = injector.resolveComponentWrapper(&module, &consumer, &dep("value"), &ctx)
    else {
        panic!("private dependency was visible")
    };
    assert!(error.contains("value") && error.contains("consumer"));
    assert!(
        injector
            .resolveComponentWrapper(&module, &consumer, &dep("consumer"), &ctx)
            .is_err()
    );
    private
        .addExportedProviderOrModule(&token("value"))
        .unwrap();
    let (_, found) = injector
        .resolveComponentWrapper(&module, &consumer, &dep("value"), &ctx)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&found, &visible));
    assert!(
        injector
            .resolveComponentWrapper(
                &module,
                &consumer,
                &DependencySpec::optional(token("missing")),
                &ctx
            )
            .unwrap()
            .is_none()
    );
    assert!(consumer.getCtorMetadata()[0].is_none());
}

#[test]
fn sparse_constructor_metadata_is_rebuilt_and_property_depth_is_counted() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    struct Product {
        first: usize,
        second: usize,
        property: Mutex<Option<Instance>>,
    }
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("sparse");
    let one = register_load_fixture(
        &module,
        NativeProvider::value(token("one"), "one", Arc::new(1usize)),
    );
    let two = register_load_fixture(
        &module,
        factory("two", Scope::DEFAULT, vec![dep("one")], |args| {
            Ok(Arc::new(number(args[0].clone()) + 1))
        }),
    );
    let three = register_load_fixture(
        &module,
        factory("three", Scope::DEFAULT, vec![dep("two")], |args| {
            Ok(Arc::new(number(args[0].clone()) + 1))
        }),
    );
    let mut constructor = NativeConstructor::sync(vec![dep("one"), dep("two")], |args| {
        Ok(Arc::new(Product {
            first: number(args[0].clone()),
            second: number(args[1].clone()),
            property: Mutex::new(None),
        }))
    });
    constructor.properties.push(PropertyDependencySpec {
        key: "property".into(),
        dependency: dep("three"),
        setter: Arc::new(|instance, value| {
            *instance
                .downcast_ref::<Product>()
                .unwrap()
                .property
                .lock()
                .unwrap() = value;
            Ok(())
        }),
    });
    let product = register_load_fixture(
        &module,
        NativeProvider::new(ProviderRegistration::class::<Product>(
            "Product",
            Scope::DEFAULT,
            None,
        ))
        .with_constructor(constructor),
    );
    product.addCtorMetadata(1, two.clone());
    assert!(product.getCtorMetadata()[0].is_none());
    // Direct parameter resolution is allowed without a dense cached metadata array.
    let args =
        block_on(injector.resolveConstructorParams(&product, &module, &STATIC_CONTEXT, None))
            .unwrap();
    assert_eq!(number(args[0].clone()), 1);
    assert_eq!(number(args[1].clone()), 2);
    assert!(Arc::ptr_eq(
        product.getCtorMetadata()[0].as_ref().unwrap(),
        &one
    ));
    block_on(injector.loadProvider(&product, &module)).unwrap();
    let result = product.instance().unwrap().downcast::<Product>().unwrap();
    assert_eq!((result.first, result.second), (1, 2));
    assert_eq!(number(result.property.lock().unwrap().clone()), 3);
    assert_eq!(product.hierarchyLevel(), three.hierarchyLevel() + 1);
    assert!(
        product
            .getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
}

#[test]
fn prepare_handles_deep_provider_graph_and_strong_cycle_on_small_stack() {
    use crate::injector::module::Module;
    const DEPTH: usize = 4096;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deep-prepare");
    let wrappers: Vec<_> = (0..DEPTH)
        .map(|i| {
            register_load_fixture(
                &module,
                factory(
                    &format!("p{i}"),
                    if i == DEPTH - 1 {
                        Scope::REQUEST
                    } else {
                        Scope::DEFAULT
                    },
                    if i + 1 < DEPTH {
                        vec![dep(&format!("p{}", i + 1))]
                    } else {
                        vec![]
                    },
                    |_| panic!("prepare must not construct"),
                ),
            )
        })
        .collect();
    let first = wrappers[0].clone();
    let last = wrappers[DEPTH - 1].clone();
    let result = thread::Builder::new()
        .stack_size(128 * 1024)
        .spawn(move || {
            injector.prepare(&module, &first).unwrap();
            assert!(!first.isDependencyTreeStatic());
            assert!(Arc::ptr_eq(
                first.getCtorMetadata()[0].as_ref().unwrap(),
                &module.getProviderByKey(&token("p1")).unwrap()
            ));
            last.set_native_constructor(NativeConstructor::sync(
                vec![dep("p0")],
                |_| unreachable!(),
            ));
            let error = injector.prepare(&module, &first).unwrap_err();
            assert!(error.to_lowercase().contains("circular"));
            (module, first, last)
        })
        .unwrap()
        .join()
        .unwrap();
    // Keep all nodes alive until the edge graph has been detached on this
    // ordinary-stack thread; the test measures prepare, not recursive Drop.
    drop(result);
    for w in &wrappers {
        w.removeCtorMetadata(0);
    }
}

#[test]
fn prototype_publication_preserves_pending_host_and_resolved_instance() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("prototype");
    let count = Arc::new(AtomicUsize::new(0));
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registration = ProviderRegistration::class::<usize>("Prototype", Scope::DEFAULT, None);
    if let Provider::Class {
        metatype: Metatype::Class { prototype, .. },
        ..
    } = &mut registration.provider
    {
        *prototype = Some(Arc::new({
            let count = count.clone();
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                Arc::new(0usize)
            }
        }));
    }
    let mut constructor = NativeConstructor::sync(vec![], |_| unreachable!());
    constructor.factory = Arc::new({
        let ready = ready.clone();
        move |_| {
            let ready = ready.clone();
            Box::pin(poll_fn(move |_| {
                if ready.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(Arc::new(42usize) as Instance))
                } else {
                    Poll::Pending
                }
            }))
        }
    });
    let w = register_load_fixture(
        &module,
        NativeProvider::new(registration).with_constructor(constructor),
    );
    let original_host = w.getInstanceByContextId(&STATIC_CONTEXT, None);
    injector.loadPrototype(&w);
    injector.loadPrototype(&w);
    assert!(Arc::ptr_eq(
        &original_host,
        &w.getInstanceByContextId(&STATIC_CONTEXT, None)
    ));
    assert_eq!(number(w.instance()), 0);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let mut owner = injector.loadInstance(&w, &module, &STATIC_CONTEXT, None);
    let mut waiter = injector.loadInstance(&w, &module, &STATIC_CONTEXT, None);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(owner.as_mut().poll(&mut cx).is_pending());
    assert!(waiter.as_mut().poll(&mut cx).is_pending());
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| injector.loadPrototype(&w));
        }
    });
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(Arc::ptr_eq(
        &original_host,
        &w.getInstanceByContextId(&STATIC_CONTEXT, None)
    ));
    ready.store(true, Ordering::SeqCst);
    let Poll::Ready(Ok(a)) = owner.as_mut().poll(&mut cx) else {
        panic!("owner did not settle")
    };
    let Poll::Ready(Ok(b)) = waiter.as_mut().poll(&mut cx) else {
        panic!("waiter did not settle")
    };
    assert!(Arc::ptr_eq(&a, &b));
    injector.loadPrototype(&w);
    assert_eq!(number(w.instance()), 42);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let f = register_load_fixture(
        &module,
        factory("factory", Scope::DEFAULT, vec![], |_| Ok(Arc::new(3usize))),
    );
    injector.loadPrototype(&f);
    assert!(f.instance().is_none());
}

fn register_test_enhancer(
    module: &Arc<crate::injector::module::Module>,
    host: &Arc<InstanceWrapper>,
    mut p: NativeProvider,
) -> Arc<InstanceWrapper> {
    // A custom factory descriptor does not imply a class decorator.
    let wrapper = module.addInjectable(p.registration, None);
    host.addEnhancerMetadata(wrapper.clone());
    if let Some(c) = p.constructor.take() {
        wrapper.set_native_constructor(c);
    }
    wrapper
}

#[test]
fn provider_bootstrap_loads_transient_enhancer_only_after_host_is_ready() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("enhancers");
    let host = register_load_fixture(
        &module,
        factory("host", Scope::DEFAULT, vec![], |_| Ok(Arc::new(19usize))),
    );
    let transient_calls = Arc::new(AtomicUsize::new(0));
    let enhancer = register_test_enhancer(
        &module,
        &host,
        factory("enhancer", Scope::TRANSIENT, vec![dep("host")], {
            let calls = transient_calls.clone();
            move |args| {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(number(args[0].clone()), 19);
                Ok(Arc::new(20usize))
            }
        }),
    );
    let normal_calls = Arc::new(AtomicUsize::new(0));
    let normal = register_test_enhancer(
        &module,
        &host,
        factory("normal", Scope::DEFAULT, vec![], {
            let calls = normal_calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(21usize))
            }
        }),
    );
    let consumer = register_load_fixture(
        &module,
        factory("consumer", Scope::DEFAULT, vec![dep("host")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    block_on(injector.loadProvider(&consumer, &module)).unwrap();
    assert_eq!(number(host.instance()), 19);
    assert_eq!(transient_calls.load(Ordering::SeqCst), 0);
    block_on(injector.loadProvider(&host, &module)).unwrap();
    block_on(injector.loadProvider(&host, &module)).unwrap();
    assert_eq!(transient_calls.load(Ordering::SeqCst), 1);
    let slot = enhancer.getInstanceByContextId(&STATIC_CONTEXT, Some(&host.runtime_inquirer_id()));
    assert_eq!(number(slot.lock().unwrap().instance.clone()), 20);
    assert_eq!(normal_calls.load(Ordering::SeqCst), 0);
    block_on(injector.loadInjectable(&normal, &module)).unwrap();
    assert_eq!(normal_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn controller_bootstrap_and_request_enhancers_respect_scope() {
    use crate::injector::{
        constants::STATIC_CONTEXT,
        module::{HostCollection, Module},
    };
    struct Controller;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("controllers");
    let registration =
        ProviderRegistration::class::<Controller>("Controller", Scope::DEFAULT, None);
    let key = registration.token.clone();
    module.addController(registration);
    let controller = module
        .getWrapper(&key, HostCollection::Controllers)
        .unwrap();
    controller.set_native_constructor(NativeConstructor::sync(vec![], |_| {
        Ok(Arc::new(Controller))
    }));
    let calls = Arc::new(AtomicUsize::new(0));
    let transient = register_test_enhancer(
        &module,
        &controller,
        factory("transient", Scope::TRANSIENT, vec![], {
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(5usize))
            }
        }),
    );
    let normal = register_test_enhancer(
        &module,
        &controller,
        factory("normal", Scope::DEFAULT, vec![], {
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(6usize))
            }
        }),
    );
    block_on(injector.loadController(&controller, &module)).unwrap();
    assert!(controller.instance().unwrap().is::<Controller>());
    assert_eq!(number(normal.instance()), 6);
    assert_eq!(
        number(
            transient
                .getInstanceByContextId(&STATIC_CONTEXT, Some(&controller.runtime_inquirer_id()))
                .lock()
                .unwrap()
                .instance
                .clone()
        ),
        5
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // An enhancer's transitive request dependency must already affect its
    // controller's scope during the first top-level prepare, before any load.
    struct ScopedController;
    let registration =
        ProviderRegistration::class::<ScopedController>("ScopedController", Scope::DEFAULT, None);
    let key = registration.token.clone();
    module.addController(registration);
    let scoped = module
        .getWrapper(&key, HostCollection::Controllers)
        .unwrap();
    scoped.set_native_constructor(NativeConstructor::sync(vec![], |_| {
        Ok(Arc::new(ScopedController))
    }));
    register_load_fixture(
        &module,
        factory("request_dep", Scope::REQUEST, vec![], |_| {
            Ok(Arc::new(23usize))
        }),
    );
    let e = register_test_enhancer(
        &module,
        &scoped,
        factory(
            "request_enhancer",
            Scope::DEFAULT,
            vec![dep("request_dep")],
            {
                let calls = calls.clone();
                move |args| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(args[0].clone().unwrap())
                }
            },
        ),
    );
    block_on(injector.loadController(&scoped, &module)).unwrap();
    assert!(!scoped.isDependencyTreeStatic());
    assert!(scoped.instance().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    for _ in 0..2 {
        let context = ContextId::new();
        assert!(
            block_on(injector.loadPerContext(&scoped, &module, &context))
                .unwrap()
                .is::<ScopedController>()
        );
        assert_eq!(
            number(
                e.getInstanceByContextId(&context, None)
                    .lock()
                    .unwrap()
                    .instance
                    .clone()
            ),
            23
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn bootstrap_skips_transient_and_request_providers_but_validates_metadata() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("skip");
    let dep_wrapper = register_load_fixture(
        &module,
        NativeProvider::value(token("dep"), "dep", Arc::new(8usize)),
    );
    for (name, scope) in [("transient", Scope::TRANSIENT), ("request", Scope::REQUEST)] {
        let w = register_load_fixture(
            &module,
            factory(name, scope, vec![dep("dep")], |_| {
                panic!("top-level scoped factory must not run")
            }),
        );
        block_on(injector.loadProvider(&w, &module)).unwrap();
        assert!(Arc::ptr_eq(
            w.getCtorMetadata()[0].as_ref().unwrap(),
            &dep_wrapper
        ));
        assert!(w.instance().is_none());
    }
    let w = register_load_fixture(
        &module,
        factory(
            "invalid",
            Scope::REQUEST,
            vec![dep("missing")],
            |_| unreachable!(),
        ),
    );
    assert!(
        block_on(injector.loadProvider(&w, &module))
            .unwrap_err()
            .contains("missing")
    );
}

#[test]
fn direct_host_resolution_links_request_scope_before_any_constructor() {
    use crate::injector::{constants::STATIC_CONTEXT, injector::ResolutionContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("direct-scopes");
    let calls = Arc::new(AtomicUsize::new(0));
    let request = register_load_fixture(
        &module,
        factory("request", Scope::REQUEST, vec![], {
            let calls = calls.clone();
            move |_| Ok(Arc::new(calls.fetch_add(1, Ordering::SeqCst)))
        }),
    );
    let consumer = register_load_fixture(
        &module,
        factory("consumer", Scope::DEFAULT, vec![dep("request")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    // Fresh graph: no prepare() and no InstanceLoader.
    assert!(consumer.getCtorMetadata().is_empty());
    let first_context = ContextId::new();
    let second_context = ContextId::new();
    let a = block_on(injector.loadInstance(&consumer, &module, &first_context, None)).unwrap();
    let b = block_on(injector.resolveComponentHost(
        &consumer,
        &module,
        &ResolutionContext {
            contextId: second_context.clone(),
            inquirer: None,
            effectiveInquirerId: None,
        },
    ))
    .unwrap();
    assert!(Arc::ptr_eq(
        consumer.getCtorMetadata()[0].as_ref().unwrap(),
        &request
    ));
    assert!(!Arc::ptr_eq(&a, &b));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(consumer.instance().is_none());
    assert!(block_on(injector.loadInstance(&consumer, &module, &STATIC_CONTEXT, None)).is_err());
    assert!(Arc::ptr_eq(
        &a,
        &block_on(injector.loadInstance(&consumer, &module, &first_context, None)).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &b,
        &block_on(injector.loadInstance(&consumer, &module, &second_context, None)).unwrap()
    ));
}

#[test]
fn direct_transient_cycle_is_rejected_before_allocating_inquirer_chain() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("transient-cycle");
    let a = register_load_fixture(
        &module,
        factory("a", Scope::TRANSIENT, vec![dep("b")], |_| {
            panic!("cycle must fail before construction")
        }),
    );
    let b = register_load_fixture(
        &module,
        factory("b", Scope::TRANSIENT, vec![dep("a")], |_| {
            panic!("cycle must fail before construction")
        }),
    );
    let context = ContextId::new();
    assert!(
        block_on(injector.loadInstance(&a, &module, &context, None))
            .err()
            .unwrap()
            .to_lowercase()
            .contains("circular")
    );
    assert!(a.getExistingInstancesByContextId(&context).is_empty());
    assert!(b.getExistingInstancesByContextId(&context).is_empty());
}

#[test]
fn explicit_enhancer_list_isolated_by_context_and_inquirer_without_metadata_mutation() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("explicit-enhancer-list");
    let host = register_load_fixture(
        &module,
        factory("host", Scope::DEFAULT, vec![], |_| Ok(Arc::new(0usize))),
    );
    let other = register_load_fixture(
        &module,
        factory("other", Scope::DEFAULT, vec![], |_| Ok(Arc::new(1usize))),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let p = factory("e", Scope::TRANSIENT, vec![], {
        let calls = calls.clone();
        move |_| Ok(Arc::new(calls.fetch_add(1, Ordering::SeqCst)))
    });
    let enhancer = module.addInjectable(p.registration, None);
    enhancer.set_native_constructor(p.constructor.unwrap());
    let a = ContextId::new();
    let b = ContextId::new();
    let load = |ctx: &ContextId, inquirer: &Arc<InstanceWrapper>| {
        block_on(injector.load_enhancers_per_context_with(
            &module,
            ctx,
            Some(inquirer.clone()),
            vec![enhancer.clone()],
        ))
        .unwrap();
    };
    load(&STATIC_CONTEXT, &host);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    load(&a, &host);
    load(&a, &host);
    load(&b, &host);
    load(&a, &other);
    let get = |ctx: &ContextId, inquirer: &Arc<InstanceWrapper>| {
        enhancer
            .getInstanceByContextId(ctx, Some(&inquirer.runtime_inquirer_id()))
            .lock()
            .unwrap()
            .instance
            .clone()
            .unwrap()
    };
    let x = get(&a, &host);
    let y = get(&b, &host);
    let z = get(&a, &other);
    assert!(!Arc::ptr_eq(&x, &y));
    assert!(!Arc::ptr_eq(&x, &z));
    assert!(!Arc::ptr_eq(&y, &z));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert!(host.isDependencyTreeStatic());
    assert!(host.getEnhancersMetadata().is_empty());
    assert!(other.getEnhancersMetadata().is_empty());
}

#[test]
fn durable_constructor_property_and_transient_payloads_use_correct_context() {
    struct Tenant {
        constructor: Instance,
        logger: Instance,
        property: Mutex<Option<Instance>>,
    }
    struct User {
        constructor: Instance,
        property: Mutex<Option<Instance>>,
    }
    let mut root = ModuleMetadata::new::<Root>("durable-payloads");
    let mut tenant_registration =
        ProviderRegistration::class::<Tenant>("Tenant", Scope::REQUEST, Some(true));
    tenant_registration.durable = Some(true);
    let mut ctor = NativeConstructor::sync(vec![dep("REQUEST"), dep("logger")], |args| {
        Ok(Arc::new(Tenant {
            constructor: args[0].clone().unwrap(),
            logger: args[1].clone().unwrap(),
            property: Mutex::new(None),
        }))
    });
    ctor.properties.push(PropertyDependencySpec {
        key: "property".into(),
        dependency: dep("REQUEST"),
        setter: Arc::new(|instance, value| {
            *instance
                .downcast_ref::<Tenant>()
                .unwrap()
                .property
                .lock()
                .unwrap() = value;
            Ok(())
        }),
    });
    let mut user_ctor = NativeConstructor::sync(vec![dep("REQUEST")], |args| {
        Ok(Arc::new(User {
            constructor: args[0].clone().unwrap(),
            property: Mutex::new(None),
        }))
    });
    user_ctor.properties.push(PropertyDependencySpec {
        key: "property".into(),
        dependency: dep("REQUEST"),
        setter: Arc::new(|instance, value| {
            *instance
                .downcast_ref::<User>()
                .unwrap()
                .property
                .lock()
                .unwrap() = value;
            Ok(())
        }),
    });
    root.providers = vec![
        NativeProvider::new(tenant_registration).with_constructor(ctor),
        factory("logger", Scope::TRANSIENT, vec![dep("REQUEST")], |args| {
            Ok(args[0].clone().unwrap())
        }),
        NativeProvider::new(ProviderRegistration::class::<User>(
            "User",
            Scope::REQUEST,
            None,
        ))
        .with_constructor(user_ctor),
    ];
    let (_container, module) = build(root).unwrap();
    // Two separate durable parents; both payload-present and payload-absent.
    for payload_present in [true, false] {
        let parent = ContextId::new();
        let context = ContextId::new();
        let request = Arc::new(7usize) as Instance;
        let payload = Arc::new(42usize) as Instance;
        if payload_present {
            context.set_payload(Some(payload.clone()));
        }
        context.set_parent_resolver(Some(Arc::new(move |_| parent.clone())));
        module
            .registerRequestByContextId(request.clone(), &context)
            .unwrap();
        let tenant = block_on(module.resolve(
            &InjectionToken::of::<Tenant>(),
            Some(context.clone()),
            Default::default(),
        ))
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Tenant>()
        .unwrap();
        let expected = if payload_present { &payload } else { &request };
        assert!(Arc::ptr_eq(&tenant.constructor, expected));
        assert!(Arc::ptr_eq(&tenant.logger, expected));
        assert!(Arc::ptr_eq(
            tenant.property.lock().unwrap().as_ref().unwrap(),
            expected
        ));
        let user = block_on(module.resolve(
            &InjectionToken::of::<User>(),
            Some(context),
            Default::default(),
        ))
        .unwrap()
        .one()
        .unwrap()
        .downcast::<User>()
        .unwrap();
        assert!(Arc::ptr_eq(&user.constructor, &request));
        assert!(Arc::ptr_eq(
            user.property.lock().unwrap().as_ref().unwrap(),
            &request
        ));
    }
}

#[test]
fn native_optional_property_missing_and_found_failure_are_distinct() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    struct Holder {
        property: Mutex<usize>,
    }
    let module = Module::new::<Root>("optional-property");
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let setter: PropertySetter = Arc::new(|instance, value| {
        *instance
            .downcast_ref::<Holder>()
            .unwrap()
            .property
            .lock()
            .unwrap() = number(value);
        Ok(())
    });
    for (name, scope, target) in [
        ("missing", Scope::DEFAULT, "absent"),
        ("found_static", Scope::DEFAULT, "broken"),
        ("found_request", Scope::REQUEST, "broken"),
    ] {
        let mut ctor = NativeConstructor::sync(vec![], |_| {
            Ok(Arc::new(Holder {
                property: Mutex::new(17),
            }))
        });
        ctor.properties.push(PropertyDependencySpec {
            key: "property".into(),
            dependency: DependencySpec::optional(token(target)),
            setter: setter.clone(),
        });
        // Native factory descriptors can also carry an explicit property setter.
        let mut p = factory(name, scope, vec![], |_| unreachable!());
        p.constructor = Some(ctor);
        register_load_fixture(&module, p);
    }
    register_load_fixture(
        &module,
        factory("broken", Scope::TRANSIENT, vec![], |_| {
            Err("optional found but failed".into())
        }),
    );
    for name in ["missing", "found_static"] {
        let wrapper = module.getProviderByKey(&token(name)).unwrap();
        let value = block_on(injector.loadInstance(&wrapper, &module, &STATIC_CONTEXT, None))
            .unwrap()
            .downcast::<Holder>()
            .unwrap();
        assert_eq!(*value.property.lock().unwrap(), 17);
    }
    let request = module.getProviderByKey(&token("found_request")).unwrap();
    let context = ContextId::new();
    assert_eq!(
        block_on(injector.loadInstance(&request, &module, &context, None))
            .err()
            .unwrap(),
        "optional found but failed"
    );
}

// CP25: native typed ForwardRef is a weak handle to a concrete scoped host.
fn class_fixture<T: Send + Sync + 'static>(
    module: &Arc<crate::injector::module::Module>,
    name: &str,
    scope: Scope,
    durable: Option<bool>,
    dependencies: Vec<DependencySpec>,
    factory: impl Fn(Vec<Option<Instance>>) -> Result<Instance, String> + Send + Sync + 'static,
) -> Arc<InstanceWrapper> {
    register_load_fixture(
        module,
        NativeProvider::new(ProviderRegistration::class::<T>(name, scope, durable))
            .with_constructor(NativeConstructor::sync(dependencies, factory)),
    )
}
struct DeferredOwner(Arc<ForwardRef<DeferredTarget>>);
struct DeferredTarget(Option<Arc<DeferredOwner>>);
fn forward_target() -> DependencySpec {
    DependencySpec::forwardRef::<DeferredTarget>(InjectionToken::of::<DeferredTarget>())
}
fn deferred_owner(args: Vec<Option<Instance>>) -> Result<Instance, String> {
    let handle = args[0]
        .clone()
        .unwrap()
        .downcast::<ForwardRef<DeferredTarget>>()
        .unwrap();
    Ok(Arc::new(DeferredOwner(handle)))
}
fn owner_value(value: Instance) -> Arc<DeferredOwner> {
    value.downcast::<DeferredOwner>().unwrap()
}
#[test]
fn deferred_singleton_cycle_is_completed_without_separate_bootstrap_job() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-singleton");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::DEFAULT,
        None,
        vec![forward_target()],
        |args| {
            let a = owner_value(deferred_owner(args)?);
            assert!(
                a.0.get().is_err(),
                "constructor must not see an uninitialized target"
            );
            Ok(a)
        },
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::DEFAULT,
        None,
        vec![DependencySpec::required(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(DeferredTarget(Some(owner_value(
                args[0].clone().unwrap(),
            )))))
        },
    );
    let value =
        owner_value(block_on(injector.loadInstance(&a, &module, &STATIC_CONTEXT, None)).unwrap());
    let target = value.0.get().unwrap();
    assert!(Arc::ptr_eq(target.0.as_ref().unwrap(), &value));
    assert!(Arc::ptr_eq(
        &target,
        &b.instance().unwrap().downcast::<DeferredTarget>().unwrap()
    ));
    let weak = Arc::downgrade(&target);
    drop(target);
    drop(b);
    drop(a);
    drop(module);
    drop(injector);
    assert!(weak.upgrade().is_none());
    assert!(value.0.get().is_err());
}
#[test]
fn deferred_request_cycle_isolated_and_context_is_not_retained() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-request");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::DEFAULT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        None,
        vec![DependencySpec::required(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(DeferredTarget(Some(owner_value(
                args[0].clone().unwrap(),
            )))))
        },
    );
    block_on(injector.loadProvider(&a, &module)).unwrap();
    assert!(!a.isDependencyTreeStatic());
    assert!(a.instance().is_none());
    assert!(block_on(injector.loadInstance(&a, &module, &STATIC_CONTEXT, None)).is_err());
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    let v1 = owner_value(block_on(injector.loadInstance(&a, &module, &c1, None)).unwrap());
    let v2 = owner_value(block_on(injector.loadInstance(&a, &module, &c2, None)).unwrap());
    let t1 = v1.0.get().unwrap();
    let t2 = v2.0.get().unwrap();
    assert!(Arc::ptr_eq(t1.0.as_ref().unwrap(), &v1));
    assert!(Arc::ptr_eq(t2.0.as_ref().unwrap(), &v2));
    assert!(!Arc::ptr_eq(&t1, &t2));
    assert!(Arc::ptr_eq(
        &v1,
        &owner_value(block_on(injector.loadInstance(&a, &module, &c1, None)).unwrap())
    ));
    let weak = Arc::downgrade(&t1);
    let context = Arc::downgrade(&c1.inner);
    drop(t1);
    drop(c1);
    assert!(context.upgrade().is_none());
    assert!(weak.upgrade().is_none());
    assert!(v1.0.get().is_err());
    assert!(v2.0.get().is_ok());
    assert!(b.getExistingInstancesByContextId(&c2).len() == 1);
}
#[test]
fn deferred_failure_propagates_through_cached_strong_parent_and_retries_target_only() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-retry");
    let owner_count = Arc::new(AtomicUsize::new(0));
    let target_count = Arc::new(AtomicUsize::new(0));
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        {
            let calls = owner_count.clone();
            move |args| {
                calls.fetch_add(1, Ordering::SeqCst);
                deferred_owner(args)
            }
        },
    );
    class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], {
        let calls = target_count.clone();
        move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("deferred target failed".into())
            } else {
                Ok(Arc::new(DeferredTarget(None)))
            }
        }
    });
    let parent = register_load_fixture(
        &module,
        factory(
            "parent",
            Scope::DEFAULT,
            vec![DependencySpec::required(
                InjectionToken::of::<DeferredOwner>(),
            )],
            |args| Ok(args[0].clone().unwrap()),
        ),
    );
    let ctx = ContextId::new();
    let first = block_on(injector.loadInstance(&parent, &module, &ctx, None));
    assert_eq!(first.err().unwrap(), "deferred target failed");
    let cached = owner_value(
        a.getInstanceByContextId(&ctx, None)
            .lock()
            .unwrap()
            .instance
            .clone()
            .unwrap(),
    );
    assert!(cached.0.get().is_err());
    let result =
        owner_value(block_on(injector.loadInstance(&parent, &module, &ctx, None)).unwrap());
    assert!(Arc::ptr_eq(&cached, &result));
    assert!(result.0.get().is_ok());
    assert_eq!(owner_count.load(Ordering::SeqCst), 1);
    assert_eq!(target_count.load(Ordering::SeqCst), 2);
}
#[test]
fn deferred_durable_retry_after_origin_request_drops_rebuilds_failed_parent_host() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("durable-deferred");
    let owners = Arc::new(AtomicUsize::new(0));
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        Some(true),
        vec![forward_target()],
        {
            let owners = owners.clone();
            move |args| {
                owners.fetch_add(1, Ordering::SeqCst);
                deferred_owner(args)
            }
        },
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, Some(true), vec![], {
        let attempts = attempts.clone();
        move |_| {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("durable failed".into())
            } else {
                Ok(Arc::new(DeferredTarget(None)))
            }
        }
    });
    let parent = ContextId::new();
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    for ctx in [&c1, &c2] {
        let parent = parent.clone();
        ctx.set_parent_resolver(Some(Arc::new(move |_| parent.clone())));
    }
    assert_eq!(
        block_on(injector.loadInstance(&a, &module, &c1, None))
            .err()
            .unwrap(),
        "durable failed"
    );
    assert!(a.getExistingInstancesByContextId(&parent).is_empty());
    assert_eq!(owners.load(Ordering::SeqCst), 1);
    let origin = Arc::downgrade(&c1.inner);
    drop(c1);
    assert!(origin.upgrade().is_none());
    let second = owner_value(block_on(injector.loadInstance(&a, &module, &c2, None)).unwrap());
    assert_eq!(owners.load(Ordering::SeqCst), 2);
    assert!(second.0.get().is_ok());
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    drop(c2);
    drop(parent);
    assert!(second.0.get().is_err());
}
#[test]
fn deferred_durable_owner_rejects_shorter_lived_target() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("invalid-durable-deferred");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        Some(true),
        vec![forward_target()],
        |_| panic!("invalid host must not construct"),
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        Some(false),
        vec![],
        |_| panic!("invalid target must not construct"),
    );
    let parent = ContextId::new();
    let ctx = ContextId::new();
    ctx.set_parent_resolver(Some(Arc::new(move |_| parent.clone())));
    assert!(
        block_on(injector.loadInstance(&a, &module, &ctx, None))
            .err()
            .unwrap()
            .contains("outlives")
    );
    assert!(b.getExistingInstancesByContextId(&ctx).is_empty());
}
#[test]
fn deferred_cancelled_target_notifies_waiter_then_cached_owner_retries() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-cancel");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        None,
        vec![],
        |_| unreachable!(),
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    b.set_native_constructor(NativeConstructor {
        dependencies: vec![],
        properties: vec![],
        factory: Arc::new({
            let attempts = attempts.clone();
            move |_| {
                let i = attempts.fetch_add(1, Ordering::SeqCst);
                Box::pin(poll_fn(move |_| {
                    if i == 0 {
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(Arc::new(DeferredTarget(None)) as Instance))
                    }
                }))
            }
        }),
    });
    let ctx = ContextId::new();
    let mut owner = injector.loadInstance(&a, &module, &ctx, None);
    let mut waiter = injector.loadInstance(&a, &module, &ctx, None);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(owner.as_mut().poll(&mut cx).is_pending());
    assert!(waiter.as_mut().poll(&mut cx).is_pending());
    drop(owner);
    let Poll::Ready(Err(error)) = waiter.as_mut().poll(&mut cx) else {
        panic!("waiter must observe cancellation")
    };
    assert!(error.contains("cancelled"));
    drop(waiter);
    let value = owner_value(block_on(injector.loadInstance(&a, &module, &ctx, None)).unwrap());
    assert!(value.0.get().is_ok());
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}
#[test]
fn deferred_concurrent_same_context_constructs_once_and_injectors_are_independent() {
    use crate::injector::module::Module;
    let container = Arc::new(NestContainer::default());
    let injector = Injector::new(container.clone());
    let other_injector = Injector::new(container);
    let module = Module::new::<Root>("deferred-concurrent");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let calls = Arc::new(AtomicUsize::new(0));
    class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], {
        let calls = calls.clone();
        move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(5));
            Ok(Arc::new(DeferredTarget(None)))
        }
    });
    let ctx = ContextId::new();
    let barrier = Barrier::new(8);
    thread::scope(|scope| {
        let jobs: Vec<_> = (0..8)
            .map(|i| {
                let (a, module, ctx, barrier) = (&a, &module, &ctx, &barrier);
                let injector = if i % 2 == 0 {
                    &injector
                } else {
                    &other_injector
                };
                scope.spawn(move || {
                    barrier.wait();
                    let value =
                        owner_value(block_on(injector.loadInstance(a, module, ctx, None)).unwrap());
                    value.0.get().unwrap()
                })
            })
            .collect();
        let targets: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
        assert!(
            targets
                .iter()
                .all(|target| Arc::ptr_eq(target, &targets[0]))
        );
    });
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
#[test]
fn deferred_rejects_invalidated_host_without_resurrecting_target() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-detach");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b =
        class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], |_| {
            Ok(Arc::new(DeferredTarget(None)))
        });
    let ctx = ContextId::new();
    let value = owner_value(block_on(injector.loadInstance(&a, &module, &ctx, None)).unwrap());
    let host = b.getInstanceByContextId(&ctx, None);
    b.removeInstanceByContextId(&ctx, None);
    assert!(host.lock().unwrap().isResolved); // even with an externally retained old host
    assert!(value.0.get().is_err());
    assert!(
        block_on(injector.loadInstance(&a, &module, &ctx, None))
            .err()
            .unwrap()
            .contains("expired")
    );
    assert!(b.getExistingInstancesByContextId(&ctx).is_empty());
}
#[test]
fn deferred_detachment_during_target_constructor_does_not_publish_instance() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-detach-pending");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        None,
        vec![],
        |_| unreachable!(),
    );
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    b.set_native_constructor(NativeConstructor {
        dependencies: vec![],
        properties: vec![],
        factory: Arc::new({
            let ready = ready.clone();
            move |_| {
                let ready = ready.clone();
                Box::pin(poll_fn(move |_| {
                    if ready.load(Ordering::SeqCst) {
                        Poll::Ready(Ok(Arc::new(DeferredTarget(None)) as Instance))
                    } else {
                        Poll::Pending
                    }
                }))
            }
        }),
    });
    let ctx = ContextId::new();
    let mut result = injector.loadInstance(&a, &module, &ctx, None);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(result.as_mut().poll(&mut cx).is_pending());
    b.detachFromDependencies();
    ready.store(true, Ordering::SeqCst);
    let Poll::Ready(Err(error)) = result.as_mut().poll(&mut cx) else {
        panic!("must report detached target")
    };
    assert!(error.contains("detached"));
    let host = b.getInstanceByContextId(&ctx, None);
    let slot = host.lock().unwrap();
    assert!(!slot.isPending && !slot.isResolved && slot.instance.is_none());
}
#[test]
fn deferred_property_and_optional_missing_target_are_resolved_in_scope() {
    use crate::injector::module::Module;
    struct PropertyOwner(Mutex<Option<Arc<ForwardRef<DeferredTarget>>>>);
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("deferred-property");
    let owner = class_fixture::<PropertyOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![],
        |_| unreachable!(),
    );
    let mut ctor = NativeConstructor::sync(
        vec![DependencySpec::optionalForwardRef::<usize>(token("absent"))],
        |args| {
            assert!(args[0].is_none());
            Ok(Arc::new(PropertyOwner(Mutex::new(None))))
        },
    );
    ctor.properties.push(PropertyDependencySpec {
        key: "target".into(),
        dependency: forward_target(),
        setter: Arc::new(|instance, value| {
            let owner = instance.clone().downcast::<PropertyOwner>().unwrap();
            let handle = value
                .unwrap()
                .downcast::<ForwardRef<DeferredTarget>>()
                .unwrap();
            *owner.0.lock().unwrap() = Some(handle);
            Ok(())
        }),
    });
    owner.set_native_constructor(ctor);
    class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], |_| {
        Ok(Arc::new(DeferredTarget(None)))
    });
    let ctx = ContextId::new();
    let result = block_on(injector.loadInstance(&owner, &module, &ctx, None))
        .unwrap()
        .downcast::<PropertyOwner>()
        .unwrap();
    assert!(result.0.lock().unwrap().as_ref().unwrap().get().is_ok());
}

#[test]
fn deferred_transient_targets_are_isolated_by_consumer_and_request() {
    use crate::injector::module::Module;
    struct OtherOwner(Arc<ForwardRef<DeferredTarget>>);
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("transient-deferred");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "a",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<OtherOwner>(
        &module,
        "b",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        |args| {
            Ok(Arc::new(OtherOwner(
                args[0].clone().unwrap().downcast().unwrap(),
            )))
        },
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let target =
        class_fixture::<DeferredTarget>(&module, "target", Scope::TRANSIENT, None, vec![], {
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(DeferredTarget(None)))
            }
        });
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    let av = owner_value(block_on(injector.loadInstance(&a, &module, &c1, None)).unwrap());
    let bv = block_on(injector.loadInstance(&b, &module, &c1, None))
        .unwrap()
        .downcast::<OtherOwner>()
        .unwrap();
    let a2 = owner_value(block_on(injector.loadInstance(&a, &module, &c2, None)).unwrap());
    assert!(!Arc::ptr_eq(&av.0.get().unwrap(), &bv.0.get().unwrap()));
    assert!(!Arc::ptr_eq(&av.0.get().unwrap(), &a2.0.get().unwrap()));
    assert!(Arc::ptr_eq(
        &av.0.get().unwrap(),
        &owner_value(block_on(injector.loadInstance(&a, &module, &c1, None)).unwrap())
            .0
            .get()
            .unwrap()
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(target.getExistingInstancesByContextId(&c1).len(), 2);
    drop(c1);
    assert!(av.0.get().is_err());
    assert!(bv.0.get().is_err());
    assert!(a2.0.get().is_ok());
}
#[test]
fn deferred_nested_transient_inquirer_chain_keeps_distinct_targets() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("nested-transient-deferred");
    let mid = class_fixture::<DeferredOwner>(
        &module,
        "mid",
        Scope::TRANSIENT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let target =
        class_fixture::<DeferredTarget>(&module, "target", Scope::TRANSIENT, None, vec![], |_| {
            Ok(Arc::new(DeferredTarget(None)))
        });
    let mk = |name| {
        register_load_fixture(
            &module,
            factory(
                name,
                Scope::REQUEST,
                vec![DependencySpec::required(
                    InjectionToken::of::<DeferredOwner>(),
                )],
                |args| Ok(args[0].clone().unwrap()),
            ),
        )
    };
    let left = mk("left");
    let right = mk("right");
    let c = ContextId::new();
    let l = owner_value(block_on(injector.loadInstance(&left, &module, &c, None)).unwrap());
    let r = owner_value(block_on(injector.loadInstance(&right, &module, &c, None)).unwrap());
    assert!(!Arc::ptr_eq(&l, &r));
    assert!(!Arc::ptr_eq(&l.0.get().unwrap(), &r.0.get().unwrap()));
    assert_eq!(mid.getExistingInstancesByContextId(&c).len(), 2);
    assert_eq!(target.getExistingInstancesByContextId(&c).len(), 2);
}
#[test]
fn mixed_transient_request_cycle_isolated_by_cached_consumer_and_context() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("mixed-request-cycle");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "a",
        Scope::TRANSIENT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        None,
        vec![DependencySpec::required(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(DeferredTarget(Some(owner_value(
                args[0].clone().unwrap(),
            )))))
        },
    );
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    let first = owner_value(block_on(injector.loadInstance(&a, &module, &c1, None)).unwrap());
    let target = first.0.get().unwrap();
    let owned = target.0.as_ref().unwrap();
    // The cached consumer gets its own transient, not the caller's transient.
    assert!(!Arc::ptr_eq(&first, owned));
    assert!(Arc::ptr_eq(&target, &owned.0.get().unwrap()));
    assert_eq!(a.getExistingInstancesByContextId(&c1).len(), 2);
    assert_eq!(b.getExistingInstancesByContextId(&c1).len(), 1);
    let second = owner_value(block_on(injector.loadInstance(&a, &module, &c2, None)).unwrap());
    assert!(!Arc::ptr_eq(&target, &second.0.get().unwrap()));
    drop(c1);
    assert!(first.0.get().is_err());
    assert!(second.0.get().is_ok());
}
#[test]
fn deferred_singleton_to_transient_uses_static_inquirer_slot_even_on_first_request() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("singleton-transient-deferred");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "a",
        Scope::DEFAULT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b =
        class_fixture::<DeferredTarget>(&module, "target", Scope::TRANSIENT, None, vec![], |_| {
            Ok(Arc::new(DeferredTarget(None)))
        });
    let ctx = ContextId::new();
    let value = owner_value(block_on(injector.loadInstance(&a, &module, &ctx, None)).unwrap());
    let target = value.0.get().unwrap();
    assert!(b.getExistingInstancesByContextId(&ctx).is_empty());
    assert_eq!(b.getStaticTransientInstances().len(), 1);
    drop(ctx);
    let same =
        owner_value(block_on(injector.loadInstance(&a, &module, &STATIC_CONTEXT, None)).unwrap());
    assert!(Arc::ptr_eq(&value, &same));
    assert!(Arc::ptr_eq(&target, &same.0.get().unwrap()));
}
#[test]
fn deferred_durable_concurrent_waiters_share_failure_unrelated_resolution_is_not_blocked() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let container = Arc::new(NestContainer::default());
    let first = Injector::new(container.clone());
    let other = Injector::new(container);
    let module = Module::new::<Root>("durable-waiters");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        Some(true),
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        Some(true),
        vec![],
        |_| unreachable!(),
    );
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    b.set_native_constructor(NativeConstructor {
        dependencies: vec![],
        properties: vec![],
        factory: Arc::new({
            let (fail, calls) = (fail.clone(), calls.clone());
            move |_| {
                let i = calls.fetch_add(1, Ordering::SeqCst);
                let fail = fail.clone();
                Box::pin(poll_fn(move |_| {
                    if i != 0 {
                        Poll::Ready(Ok(Arc::new(DeferredTarget(None)) as Instance))
                    } else if fail.load(Ordering::SeqCst) {
                        Poll::Ready(Err("tenant deferred failure".into()))
                    } else {
                        Poll::Pending
                    }
                }))
            }
        }),
    });
    let unrelated = register_load_fixture(
        &module,
        factory("other", Scope::REQUEST, vec![], |_| Ok(Arc::new(9usize))),
    );
    let parent = ContextId::new();
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    for ctx in [&c1, &c2] {
        let parent = parent.clone();
        ctx.set_parent_resolver(Some(Arc::new(move |_| parent.clone())));
    }
    let mut f1 = first.loadInstance(&a, &module, &c1, None);
    let mut f2 = other.loadInstance(&a, &module, &c2, None);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(f1.as_mut().poll(&mut cx).is_pending());
    assert!(f2.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        number(Some(
            block_on(other.loadInstance(&unrelated, &module, &c1, None)).unwrap()
        )),
        9
    );
    fail.store(true, Ordering::SeqCst);
    for future in [&mut f1, &mut f2] {
        let Poll::Ready(Err(error)) = future.as_mut().poll(&mut cx) else {
            panic!("both waiters must fail")
        };
        assert_eq!(error, "tenant deferred failure");
    }
    drop(f1);
    drop(f2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let v = owner_value(block_on(other.loadInstance(&a, &module, &c2, None)).unwrap());
    assert!(v.0.get().is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn standalone_constructor_forward_ref_drains_target_and_prepares_scope() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("standalone-ctor");
    let owner = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::DEFAULT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let target =
        class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], |_| {
            Ok(Arc::new(DeferredTarget(None)))
        });
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    let args = |ctx: &ContextId| {
        let values =
            block_on(injector.resolveConstructorParams(&owner, &module, ctx, None)).unwrap();
        values[0]
            .clone()
            .unwrap()
            .downcast::<ForwardRef<DeferredTarget>>()
            .unwrap()
    };
    let a = args(&c1);
    let b = args(&c2);
    assert!(!Arc::ptr_eq(&a.get().unwrap(), &b.get().unwrap()));
    assert!(owner.getExistingInstancesByContextId(&c1).is_empty());
    assert_eq!(target.getExistingInstancesByContextId(&c1).len(), 1);
    drop(c1);
    assert!(a.get().is_err());
    assert!(b.get().is_ok());
}

#[test]
fn standalone_property_forward_ref_drains_before_setter_and_reports_failure() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    struct Product(Mutex<Option<Arc<ForwardRef<DeferredTarget>>>>);
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("standalone-property");
    let calls = Arc::new(AtomicUsize::new(0));
    class_fixture::<DeferredTarget>(&module, "target", Scope::DEFAULT, None, vec![], {
        let calls = calls.clone();
        move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("standalone deferred error".into())
            } else {
                Ok(Arc::new(DeferredTarget(None)))
            }
        }
    });
    let mut ctor = NativeConstructor::sync(vec![], |_| Ok(Arc::new(Product(Mutex::new(None)))));
    ctor.properties.push(PropertyDependencySpec {
        key: "target".into(),
        dependency: forward_target(),
        setter: Arc::new(|instance, value| {
            let reference = value
                .unwrap()
                .downcast::<ForwardRef<DeferredTarget>>()
                .unwrap();
            assert!(reference.get().is_ok());
            *instance
                .downcast_ref::<Product>()
                .unwrap()
                .0
                .lock()
                .unwrap() = Some(reference);
            Ok(())
        }),
    });
    let owner = register_load_fixture(
        &module,
        NativeProvider::new(ProviderRegistration::class::<Product>(
            "product",
            Scope::DEFAULT,
            None,
        ))
        .with_constructor(ctor),
    );
    let first = block_on(injector.resolveProperties(&owner, &module, &STATIC_CONTEXT, None));
    assert_eq!(first.err().unwrap(), "standalone deferred error");
    let properties =
        block_on(injector.resolveProperties(&owner, &module, &STATIC_CONTEXT, None)).unwrap();
    let value: Instance = Arc::new(Product(Mutex::new(None)));
    injector.applyProperties(&value, properties).unwrap();
    assert!(
        value
            .downcast_ref::<Product>()
            .unwrap()
            .0
            .lock()
            .unwrap()
            .is_some()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn standalone_single_forward_ref_accepts_unlisted_dependency_and_nested_alias() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("standalone-alias");
    let owner = class_fixture::<Root>(&module, "root", Scope::DEFAULT, None, vec![], |_| {
        Ok(Arc::new(Root))
    });
    let target = register_load_fixture(
        &module,
        factory("target", Scope::DEFAULT, vec![dep("base")], |args| {
            Ok(Arc::new(number(args[0].clone()) + 1))
        }),
    );
    register_load_fixture(
        &module,
        NativeProvider::value(token("base"), "base", Arc::new(42usize)),
    );
    register_load_fixture(&module, alias("alias1", "target"));
    register_load_fixture(&module, alias("alias2", "alias1"));
    let spec = DependencySpec::forwardRef::<usize>(token("alias2"));
    let value =
        block_on(injector.resolveSingleParam(&owner, &module, &spec, &STATIC_CONTEXT, None))
            .unwrap()
            .unwrap();
    let reference = value.downcast::<ForwardRef<usize>>().unwrap();
    assert_eq!(*reference.get().unwrap(), 43);
    assert!(Arc::ptr_eq(
        &reference.get().unwrap(),
        &target.instance().unwrap().downcast::<usize>().unwrap()
    ));
}

#[test]
fn acyclic_factory_forward_ref_owner_and_target_resolve_through_alias() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("factory-forward");
    let target = register_load_fixture(
        &module,
        factory("target", Scope::DEFAULT, vec![], |_| Ok(Arc::new(71usize))),
    );
    register_load_fixture(&module, alias("alias", "target"));
    let owner = register_load_fixture(
        &module,
        factory(
            "owner",
            Scope::DEFAULT,
            vec![DependencySpec::forwardRef::<usize>(token("alias"))],
            |args| {
                let reference = args[0]
                    .clone()
                    .unwrap()
                    .downcast::<ForwardRef<usize>>()
                    .unwrap();
                assert!(reference.get().is_err());
                Ok(reference)
            },
        ),
    );
    let result = block_on(injector.loadInstance(&owner, &module, &STATIC_CONTEXT, None))
        .unwrap()
        .downcast::<ForwardRef<usize>>()
        .unwrap();
    assert_eq!(*result.get().unwrap(), 71);
    assert!(Arc::ptr_eq(
        &result.get().unwrap(),
        &target.instance().unwrap().downcast::<usize>().unwrap()
    ));
}

#[test]
fn cyclic_factory_forward_ref_rejected_before_constructor_execution() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("factory-cycle");
    let owner = register_load_fixture(
        &module,
        factory(
            "owner",
            Scope::DEFAULT,
            vec![DependencySpec::forwardRef::<usize>(token("target"))],
            |_| panic!("factory in cycle must not execute"),
        ),
    );
    register_load_fixture(
        &module,
        factory("target", Scope::DEFAULT, vec![dep("owner")], |_| {
            panic!("factory in cycle must not execute")
        }),
    );
    assert!(
        block_on(injector.loadInstance(&owner, &module, &STATIC_CONTEXT, None))
            .err()
            .unwrap()
            .contains("factory provider")
    );
}

#[test]
fn singleton_strong_transient_uses_static_host_on_first_request() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("static-strong-transient");
    let calls = Arc::new(AtomicUsize::new(0));
    let target = register_load_fixture(
        &module,
        factory("target", Scope::TRANSIENT, vec![], {
            let calls = calls.clone();
            move |_| Ok(Arc::new(calls.fetch_add(1, Ordering::SeqCst)))
        }),
    );
    let owner = register_load_fixture(
        &module,
        factory("owner", Scope::DEFAULT, vec![dep("target")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let c1 = ContextId::new();
    let result = block_on(injector.loadInstance(&owner, &module, &c1, None)).unwrap();
    assert!(target.getExistingInstancesByContextId(&c1).is_empty());
    let static_slots = target.getExistingInstancesByContextId(&STATIC_CONTEXT);
    assert!(static_slots.iter().any(|slot| {
        slot.lock()
            .unwrap()
            .instance
            .as_ref()
            .is_some_and(|x| Arc::ptr_eq(x, &result))
    }));
    let static_result =
        block_on(injector.loadInstance(&owner, &module, &STATIC_CONTEXT, None)).unwrap();
    assert!(Arc::ptr_eq(&static_result, &result));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn public_deferred_barrier_rejects_unconstructed_root_without_allocating_request_slot() {
    use crate::injector::{injector::ResolutionContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("public-barrier");
    let owner = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], |_| {
        Ok(Arc::new(DeferredTarget(None)))
    });
    let ctx = ContextId::new();
    let resolution = ResolutionContext {
        contextId: ctx.clone(),
        inquirer: None,
        effectiveInquirerId: None,
    };
    assert!(block_on(injector.waitForDeferredLoads(&owner, &module, &resolution)).is_err());
    assert!(owner.getExistingInstancesByContextId(&ctx).is_empty());
    let value = owner_value(block_on(injector.loadInstance(&owner, &module, &ctx, None)).unwrap());
    assert!(block_on(injector.waitForDeferredLoads(&owner, &module, &resolution)).is_ok());
    assert!(value.0.get().is_ok());
}

#[test]
fn direct_construction_detects_replaced_host_before_publish_and_retries() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("replaced-host");
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let owner = register_load_fixture(
        &module,
        factory("owner", Scope::REQUEST, vec![], {
            let calls = calls.clone();
            let entered = entered.clone();
            let release = release.clone();
            move |_| {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    entered.wait();
                    release.wait();
                }
                Ok(Arc::new(n))
            }
        }),
    );
    let ctx = ContextId::new();
    thread::scope(|scope| {
        let pending = scope.spawn(|| block_on(injector.loadInstance(&owner, &module, &ctx, None)));
        entered.wait();
        let old = owner.getInstanceByContextId(&ctx, None);
        owner.removeInstanceByContextId(&ctx, None);
        release.wait();
        assert!(
            pending
                .join()
                .unwrap()
                .err()
                .unwrap()
                .contains("invalidated")
        );
        assert!(!old.lock().unwrap().isResolved);
        assert!(old.lock().unwrap().instance.is_none());
    });
    let result = block_on(injector.loadInstance(&owner, &module, &ctx, None)).unwrap();
    assert_eq!(*result.downcast::<usize>().unwrap(), 1);
}

#[test]
fn pure_transient_forward_cycle_reuses_ancestor_and_isolates_consumers() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("pure-transient-cycle");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::TRANSIENT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::TRANSIENT,
        None,
        vec![DependencySpec::required(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(DeferredTarget(Some(owner_value(
                args[0].clone().unwrap(),
            )))))
        },
    );
    let c1 = register_load_fixture(
        &module,
        factory("consumer1", Scope::REQUEST, vec![], |_| {
            Ok(Arc::new(1usize))
        }),
    );
    let c2 = register_load_fixture(
        &module,
        factory("consumer2", Scope::REQUEST, vec![], |_| {
            Ok(Arc::new(2usize))
        }),
    );
    let ctx = ContextId::new();
    let first =
        owner_value(block_on(injector.loadInstance(&a, &module, &ctx, Some(c1.clone()))).unwrap());
    let second = owner_value(block_on(injector.loadInstance(&a, &module, &ctx, Some(c2))).unwrap());
    let repeat = owner_value(block_on(injector.loadInstance(&a, &module, &ctx, Some(c1))).unwrap());
    assert!(Arc::ptr_eq(&first, &repeat));
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(
        first.0.get().unwrap().0.as_ref().unwrap(),
        &first
    ));
    assert!(Arc::ptr_eq(
        second.0.get().unwrap().0.as_ref().unwrap(),
        &second
    ));
    assert_eq!(a.getExistingInstancesByContextId(&ctx).len(), 2);
    assert_eq!(b.getExistingInstancesByContextId(&ctx).len(), 2);
    drop(ctx);
    assert!(first.0.get().is_err());
    assert!(second.0.get().is_err());
}

#[test]
fn pure_transient_self_forward_ref_uses_one_slot() {
    use crate::injector::module::Module;
    struct SelfRef(Arc<ForwardRef<SelfRef>>);
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("self-transient");
    let a = class_fixture::<SelfRef>(
        &module,
        "self",
        Scope::TRANSIENT,
        None,
        vec![DependencySpec::forwardRef::<SelfRef>(InjectionToken::of::<
            SelfRef,
        >())],
        |args| {
            Ok(Arc::new(SelfRef(
                args[0]
                    .clone()
                    .unwrap()
                    .downcast::<ForwardRef<SelfRef>>()
                    .unwrap(),
            )))
        },
    );
    let ctx = ContextId::new();
    let value = block_on(injector.loadInstance(&a, &module, &ctx, None))
        .unwrap()
        .downcast::<SelfRef>()
        .unwrap();
    assert!(Arc::ptr_eq(&value, &value.0.get().unwrap()));
    assert_eq!(a.getExistingInstancesByContextId(&ctx).len(), 1);
}

#[test]
fn durable_deferred_failure_evicts_transitive_dependents_and_preserves_other_tenant() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("durable-dependent-chain");
    let owners = Arc::new(AtomicUsize::new(0));
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        Some(true),
        vec![forward_target()],
        {
            let owners = owners.clone();
            move |args| {
                owners.fetch_add(1, Ordering::SeqCst);
                deferred_owner(args)
            }
        },
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    let target =
        class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, Some(true), vec![], {
            let attempts = attempts.clone();
            move |_| {
                if attempts.fetch_add(1, Ordering::SeqCst) == 1 {
                    Err("tenant failure".into())
                } else {
                    Ok(Arc::new(DeferredTarget(None)))
                }
            }
        });
    let parent = register_load_fixture(
        &module,
        factory(
            "parent",
            Scope::DEFAULT,
            vec![DependencySpec::required(
                InjectionToken::of::<DeferredOwner>(),
            )],
            |args| Ok(args[0].clone().unwrap()),
        ),
    );
    let top = register_load_fixture(
        &module,
        factory("top", Scope::DEFAULT, vec![dep("parent")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let t1 = ContextId::new();
    let t2 = ContextId::new();
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    let c3 = ContextId::new();
    for (ctx, tenant) in [(&c1, &t1), (&c2, &t2), (&c3, &t2)] {
        let tenant = tenant.clone();
        ctx.set_parent_resolver(Some(Arc::new(move |_| tenant.clone())));
    }
    let unaffected =
        owner_value(block_on(injector.loadInstance(&top, &module, &c1, None)).unwrap());
    assert_eq!(
        block_on(injector.loadInstance(&top, &module, &c2, None))
            .err()
            .unwrap(),
        "tenant failure"
    );
    for wrapper in [&a, &target, &parent, &top] {
        assert!(
            wrapper.getExistingInstancesByContextId(&t2).is_empty(),
            "failed tenant slot retained: {}",
            wrapper.name
        );
        assert_eq!(wrapper.getExistingInstancesByContextId(&t1).len(), 1);
    }
    let fresh = owner_value(block_on(injector.loadInstance(&top, &module, &c3, None)).unwrap());
    assert!(!Arc::ptr_eq(&unaffected, &fresh));
    assert!(fresh.0.get().is_ok());
    assert!(unaffected.0.get().is_ok());
    assert!(Arc::ptr_eq(
        &unaffected,
        &owner_value(block_on(injector.loadInstance(&top, &module, &c1, None)).unwrap())
    ));
    assert_eq!(owners.load(Ordering::SeqCst), 3);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[test]
fn context_deferred_barrier_retains_failure_and_isolates_injector_and_request() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let container = Arc::new(NestContainer::default());
    let injector = Injector::new(container.clone());
    let clone = injector.clone();
    let independent = Injector::new(container);
    let module = Module::new::<Root>("context-barrier");
    let owner = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let target = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::REQUEST,
        None,
        vec![],
        |_| unreachable!(),
    );
    let finish = Arc::new(std::sync::atomic::AtomicBool::new(false));
    target.set_native_constructor(NativeConstructor {
        dependencies: vec![],
        properties: vec![],
        factory: Arc::new({
            let finish = finish.clone();
            move |_| {
                let finish = finish.clone();
                Box::pin(poll_fn(move |_| {
                    if finish.load(Ordering::SeqCst) {
                        Poll::Ready(Err("deferred failure".into()))
                    } else {
                        Poll::Pending
                    }
                }))
            }
        }),
    });
    let ctx = ContextId::new();
    let other_ctx = ContextId::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut load = injector.loadInstance(&owner, &module, &ctx, None);
    assert!(load.as_mut().poll(&mut cx).is_pending());
    let mut barrier = Box::pin(clone.waitForContextDeferredLoads(&ctx));
    assert!(barrier.as_mut().poll(&mut cx).is_pending());
    assert!(block_on(independent.waitForContextDeferredLoads(&ctx)).is_ok());
    assert!(block_on(injector.waitForContextDeferredLoads(&other_ctx)).is_ok());
    finish.store(true, Ordering::SeqCst);
    assert!(matches!(load.as_mut().poll(&mut cx), Poll::Ready(Err(e)) if e=="deferred failure"));
    assert!(matches!(barrier.as_mut().poll(&mut cx), Poll::Ready(Err(e)) if e=="deferred failure"));
    assert_eq!(
        block_on(injector.waitForContextDeferredLoads(&ctx)).unwrap_err(),
        "deferred failure"
    );
    assert!(block_on(independent.waitForContextDeferredLoads(&ctx)).is_ok());
}

#[test]
fn inquirer_uses_resolved_request_scope_without_allocating_static_prototype() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("inquirer-scope");
    let parent = register_load_fixture(
        &module,
        factory("parent", Scope::REQUEST, vec![], |_| Ok(Arc::new(7usize))),
    );
    let child = register_load_fixture(
        &module,
        factory(
            "child",
            Scope::TRANSIENT,
            vec![dep(crate::injector::INQUIRER)],
            |args| Ok(args[0].clone().unwrap_or_else(|| Arc::new(0usize))),
        ),
    );
    let c1 = ContextId::new();
    let c2 = ContextId::new();
    let resolved = block_on(injector.loadInstance(&parent, &module, &c1, None)).unwrap();
    let injected =
        block_on(injector.loadInstance(&child, &module, &c1, Some(parent.clone()))).unwrap();
    assert!(Arc::ptr_eq(&resolved, &injected));
    let absent =
        block_on(injector.loadInstance(&child, &module, &c2, Some(parent.clone()))).unwrap();
    assert_eq!(number(Some(absent)), 0);
    assert!(parent.getExistingInstancesByContextId(&c2).is_empty());
    assert!(
        parent
            .getExistingInstancesByContextId(&STATIC_CONTEXT)
            .iter()
            .all(|host| !host.lock().unwrap().isResolved)
    );
}

#[test]
fn cached_local_metadata_is_revalidated_for_sparse_and_stale_property_entries() {
    use crate::injector::{injector::InjectorDependencyContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("metadata-local");
    let a = register_load_fixture(
        &module,
        factory("a", Scope::DEFAULT, vec![], |_| Ok(Arc::new(1usize))),
    );
    let b = register_load_fixture(
        &module,
        factory("b", Scope::DEFAULT, vec![], |_| Ok(Arc::new(2usize))),
    );
    let owner = register_load_fixture(
        &module,
        factory("owner", Scope::REQUEST, vec![dep("a"), dep("b")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    owner.addCtorMetadata(0, b.clone());
    owner.addPropertiesMetadata("field", b.clone());
    let constructor = InjectorDependencyContext {
        index: Some(0),
        ..Default::default()
    };
    let property = InjectorDependencyContext {
        key: Some("field".into()),
        ..Default::default()
    };
    for context in [&constructor, &property] {
        let (_, found) = injector
            .resolveComponentWrapper(&module, &owner, &dep("a"), context)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&a, &found));
        let (_, repeated) = injector
            .resolveComponentWrapper(&module, &owner, &dep("a"), context)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&found, &repeated));
    }
    let args =
        block_on(injector.resolveConstructorParams(&owner, &module, &ContextId::new(), None))
            .unwrap();
    assert_eq!(number(args[0].clone()), 1);
    assert_eq!(number(args[1].clone()), 2);
    assert!(Arc::ptr_eq(
        owner.getCtorMetadata()[1].as_ref().unwrap(),
        &b
    ));
    assert!(Arc::ptr_eq(&owner.getPropertiesMetadata()[0].wrapper, &a));
}

#[test]
fn mixed_singleton_transient_forward_cycle_survives_originating_request() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("mixed-static-cycle");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::DEFAULT,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::TRANSIENT,
        None,
        vec![DependencySpec::required(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(DeferredTarget(Some(owner_value(
                args[0].clone().unwrap(),
            )))))
        },
    );
    let request = ContextId::new();
    let owner = owner_value(block_on(injector.loadInstance(&a, &module, &request, None)).unwrap());
    let target = owner.0.get().unwrap();
    assert!(Arc::ptr_eq(&owner, target.0.as_ref().unwrap()));
    assert!(b.getExistingInstancesByContextId(&request).is_empty());
    assert_eq!(b.getStaticTransientInstances().len(), 1);
    drop(request);
    let again =
        owner_value(block_on(injector.loadInstance(&a, &module, &STATIC_CONTEXT, None)).unwrap());
    assert!(Arc::ptr_eq(&owner, &again));
    assert!(Arc::ptr_eq(&target, &again.0.get().unwrap()));
}

#[test]
fn context_deferred_barrier_keeps_first_failure_across_repeated_retries() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("barrier-retry");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        None,
        vec![forward_target()],
        deferred_owner,
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, None, vec![], {
        let attempts = attempts.clone();
        move |_| {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            Err(format!("failure {n}"))
        }
    });
    let context = ContextId::new();
    for n in 0..32 {
        assert_eq!(
            block_on(injector.loadInstance(&a, &module, &context, None))
                .err()
                .unwrap(),
            format!("failure {n}")
        );
        assert_eq!(
            block_on(injector.waitForContextDeferredLoads(&context)).unwrap_err(),
            "failure 0"
        );
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 32);
}

#[test]
fn detached_direct_transient_inquirer_cannot_leave_or_publish_a_slot() {
    use crate::injector::module::Module;
    let module = Module::new::<Root>("detached-inquirer");
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let parent = register_load_fixture(
        &module,
        factory("parent", Scope::REQUEST, vec![], |_| Ok(Arc::new(1usize))),
    );
    let other = register_load_fixture(
        &module,
        factory("other", Scope::REQUEST, vec![], |_| Ok(Arc::new(2usize))),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let target = register_load_fixture(
        &module,
        factory("target", Scope::TRANSIENT, vec![], {
            let calls = calls.clone();
            let entered = entered.clone();
            let release = release.clone();
            move |_| {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    entered.wait();
                    release.wait();
                }
                Ok(Arc::new(n))
            }
        }),
    );
    let context = ContextId::new();
    thread::scope(|scope| {
        let pending = scope.spawn(|| {
            block_on(injector.loadInstance(&target, &module, &context, Some(parent.clone())))
        });
        entered.wait();
        parent.detachFromDependencies();
        release.wait();
        assert!(pending.join().unwrap().err().unwrap().contains("detached"));
    });
    assert!(target.getExistingInstancesByContextId(&context).is_empty());
    assert!(block_on(injector.loadInstance(&target, &module, &context, Some(parent))).is_err());
    assert!(target.getExistingInstancesByContextId(&context).is_empty());
    let value = block_on(injector.loadInstance(&target, &module, &context, Some(other))).unwrap();
    assert_eq!(*value.downcast::<usize>().unwrap(), 1);
    assert_eq!(target.getExistingInstancesByContextId(&context).len(), 1);
}

#[test]
fn imported_lookup_cache_invalidates_on_precedence_export_override_and_remove() {
    use crate::injector::module::Module;
    struct Early;
    struct Late;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let root = Module::new::<Root>("cache-root");
    let early = Module::new::<Early>("early");
    let late = Module::new::<Late>("late");
    root.addImport(early.clone());
    root.addImport(late.clone());
    let late_provider = register_load_fixture(
        &late,
        factory("cached", Scope::DEFAULT, vec![], |_| Ok(Arc::new(2usize))),
    );
    late.addExportedProviderOrModule(&token("cached")).unwrap();
    for _ in 0..3 {
        let (owner, provider) = injector.lookupComponent(&root, &token("cached")).unwrap();
        assert!(Arc::ptr_eq(&owner, &late));
        assert!(Arc::ptr_eq(&provider, &late_provider));
    }
    let early_provider = register_load_fixture(
        &early,
        factory("cached", Scope::DEFAULT, vec![], |_| Ok(Arc::new(1usize))),
    );
    assert!(Arc::ptr_eq(
        &injector.lookupComponent(&root, &token("cached")).unwrap().1,
        &late_provider
    ));
    early.addExportedProviderOrModule(&token("cached")).unwrap();
    assert!(Arc::ptr_eq(
        &injector.lookupComponent(&root, &token("cached")).unwrap().1,
        &early_provider
    ));
    let replacement = register_load_fixture(
        &early,
        factory("cached", Scope::DEFAULT, vec![], |_| Ok(Arc::new(3usize))),
    );
    assert!(!Arc::ptr_eq(&replacement, &early_provider));
    assert!(Arc::ptr_eq(
        &injector.lookupComponent(&root, &token("cached")).unwrap().1,
        &replacement
    ));
    root.removeImport(&early);
    assert!(Arc::ptr_eq(
        &injector.lookupComponent(&root, &token("cached")).unwrap().1,
        &late_provider
    ));
    let local = register_load_fixture(
        &root,
        factory("cached", Scope::DEFAULT, vec![], |_| Ok(Arc::new(4usize))),
    );
    assert!(Arc::ptr_eq(
        &injector.lookupComponent(&root, &token("cached")).unwrap().1,
        &local
    ));
    assert!(Arc::ptr_eq(
        &injector
            .lookupComponentInParentModules(&root, &token("cached"))
            .unwrap()
            .1,
        &late_provider
    ));
}

#[test]
fn imported_lookup_cache_does_not_keep_intermediate_modules_alive() {
    use crate::injector::module::Module;
    struct Intermediate;
    struct Exporter;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let root = Module::new::<Root>("cache-root-drop");
    let bridge = Module::new::<Intermediate>("bridge");
    let exporter = Module::new::<Exporter>("exporter");
    let provider = register_load_fixture(
        &exporter,
        factory("cached", Scope::DEFAULT, vec![], |_| Ok(Arc::new(5usize))),
    );
    exporter
        .addExportedProviderOrModule(&token("cached"))
        .unwrap();
    bridge.addImport(exporter.clone());
    bridge
        .addExportedProviderOrModule(exporter.metatype())
        .unwrap();
    root.addImport(bridge.clone());
    assert!(Arc::ptr_eq(
        &injector.lookupComponent(&root, &token("cached")).unwrap().1,
        &provider
    ));
    let bridge_weak = Arc::downgrade(&bridge);
    drop(bridge);
    assert!(bridge_weak.upgrade().is_none());
    assert!(injector.lookupComponent(&root, &token("cached")).is_none());
    // The exporter/provider remains alive; the path, not the target, expired.
    assert!(Arc::ptr_eq(
        &exporter.getProviderByKey(&token("cached")).unwrap(),
        &provider
    ));
}

// CP29: durable/transient host ownership and exact native metadata contracts.
#[test]
fn mixed_durable_transient_forward_cycle_survives_request_drop_and_isolates_tenants() {
    use crate::injector::module::Module;
    let container = Arc::new(NestContainer::default());
    let first = Injector::new(container.clone());
    let second = Injector::new(container);
    let module = Module::new::<Root>("durable-transient-cycle");
    let a = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        Some(true),
        vec![forward_target()],
        deferred_owner,
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "target",
        Scope::TRANSIENT,
        None,
        vec![DependencySpec::required(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(DeferredTarget(Some(owner_value(
                args[0].clone().unwrap(),
            )))))
        },
    );
    let t1 = ContextId::new();
    let t2 = ContextId::new();
    let request = |tenant: &ContextId| {
        let c = ContextId::new();
        let tenant = tenant.clone();
        c.set_parent_resolver(Some(Arc::new(move |_| tenant.clone())));
        c
    };
    let c1 = request(&t1);
    let a1 = owner_value(block_on(first.loadInstance(&a, &module, &c1, None)).unwrap());
    let b1 = a1.0.get().unwrap();
    assert!(Arc::ptr_eq(&a1, b1.0.as_ref().unwrap()));
    assert!(b.getExistingInstancesByContextId(&c1).is_empty());
    assert_eq!(b.getExistingInstancesByContextId(&t1).len(), 1);
    drop(c1);
    let c2 = request(&t1);
    let again = owner_value(block_on(second.loadInstance(&a, &module, &c2, None)).unwrap());
    assert!(Arc::ptr_eq(&a1, &again));
    assert!(Arc::ptr_eq(&b1, &again.0.get().unwrap()));
    let c3 = request(&t2);
    let a2 = owner_value(block_on(second.loadInstance(&a, &module, &c3, None)).unwrap());
    let b2 = a2.0.get().unwrap();
    assert!(!Arc::ptr_eq(&a1, &a2));
    assert!(!Arc::ptr_eq(&b1, &b2));
    assert!(Arc::ptr_eq(&a2, b2.0.as_ref().unwrap()));
    let standalone = block_on(second.loadInstance(&b, &module, &c2, None))
        .unwrap()
        .downcast::<DeferredTarget>()
        .unwrap();
    assert!(!Arc::ptr_eq(&standalone, &b1));
    assert!(Arc::ptr_eq(standalone.0.as_ref().unwrap(), &a1));
    drop(c2);
    drop(c3);
    drop(t1);
    assert!(a1.0.get().is_err());
    assert!(a2.0.get().is_ok());
}

#[test]
fn durable_failure_evicts_owned_nested_transients_and_retries_via_other_injector() {
    use crate::injector::module::Module;
    let container = Arc::new(NestContainer::default());
    let first = Injector::new(container.clone());
    let other = Injector::new(container);
    let module = Module::new::<Root>("durable-owned-transients");
    let calls = Arc::new(AtomicUsize::new(0));
    let leaf = register_load_fixture(
        &module,
        factory("leaf", Scope::TRANSIENT, vec![], {
            let calls = calls.clone();
            move |_| Ok(Arc::new(calls.fetch_add(1, Ordering::SeqCst)))
        }),
    );
    let middle = register_load_fixture(
        &module,
        factory("middle", Scope::TRANSIENT, vec![dep("leaf")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let owner = class_fixture::<DeferredOwner>(
        &module,
        "owner",
        Scope::REQUEST,
        Some(true),
        vec![forward_target(), dep("middle")],
        deferred_owner,
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    let target =
        class_fixture::<DeferredTarget>(&module, "target", Scope::REQUEST, Some(true), vec![], {
            let attempts = attempts.clone();
            move |_| {
                if attempts.fetch_add(1, Ordering::SeqCst) == 1 {
                    Err("tenant failure".into())
                } else {
                    Ok(Arc::new(DeferredTarget(None)))
                }
            }
        });
    let tenant_ok = ContextId::new();
    let tenant_fail = ContextId::new();
    let request = |tenant: &ContextId| {
        let c = ContextId::new();
        let tenant = tenant.clone();
        c.set_parent_resolver(Some(Arc::new(move |_| tenant.clone())));
        c
    };
    let c1 = request(&tenant_ok);
    let c2 = request(&tenant_fail);
    let ok = owner_value(block_on(first.loadInstance(&owner, &module, &c1, None)).unwrap());
    assert_eq!(
        block_on(first.loadInstance(&owner, &module, &c2, None))
            .err()
            .unwrap(),
        "tenant failure"
    );
    for w in [&leaf, &middle, &owner, &target] {
        assert!(
            w.getExistingInstancesByContextId(&tenant_fail).is_empty(),
            "failed slot retained: {}",
            w.name
        );
        assert_eq!(w.getExistingInstancesByContextId(&tenant_ok).len(), 1);
    }
    drop(c2);
    let c3 = request(&tenant_fail);
    let retried = owner_value(block_on(other.loadInstance(&owner, &module, &c3, None)).unwrap());
    assert!(ok.0.get().is_ok());
    assert!(retried.0.get().is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(leaf.getExistingInstancesByContextId(&tenant_fail).len(), 1);
    assert_eq!(
        middle.getExistingInstancesByContextId(&tenant_fail).len(),
        1
    );
}

#[test]
fn cancelled_durable_constructor_evicts_owned_transient_generation() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("durable-cancel");
    let calls = Arc::new(AtomicUsize::new(0));
    let leaf = register_load_fixture(
        &module,
        factory("leaf", Scope::TRANSIENT, vec![], {
            let calls = calls.clone();
            move |_| Ok(Arc::new(calls.fetch_add(1, Ordering::SeqCst)))
        }),
    );
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut owner = factory(
        "owner",
        Scope::REQUEST,
        vec![dep("leaf")],
        |_| unreachable!(),
    );
    owner.registration.durable = Some(true);
    owner.constructor.as_mut().unwrap().factory = Arc::new({
        let ready = ready.clone();
        move |args| {
            let ready = ready.clone();
            let value = args[0].clone().unwrap();
            Box::pin(poll_fn(move |_| {
                if ready.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(value.clone()))
                } else {
                    Poll::Pending
                }
            }))
        }
    });
    let owner = register_load_fixture(&module, owner);
    let parent = ContextId::new();
    let ctx = ContextId::new();
    ctx.set_parent_resolver(Some(Arc::new({
        let parent = parent.clone();
        move |_| parent.clone()
    })));
    let mut future = injector.loadInstance(&owner, &module, &ctx, None);
    let mut waiter = injector.loadInstance(&owner, &module, &ctx, None);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(future.as_mut().poll(&mut cx).is_pending());
    assert!(waiter.as_mut().poll(&mut cx).is_pending());
    assert_eq!(leaf.getExistingInstancesByContextId(&parent).len(), 1);
    drop(future);
    assert!(
        matches!(waiter.as_mut().poll(&mut cx), Poll::Ready(Err(e)) if e.contains("cancelled"))
    );
    drop(waiter);
    assert!(leaf.getExistingInstancesByContextId(&parent).is_empty());
    assert!(owner.getExistingInstancesByContextId(&parent).is_empty());
    ready.store(true, Ordering::SeqCst);
    assert_eq!(
        number(Some(
            block_on(injector.loadInstance(&owner, &module, &ctx, None)).unwrap()
        )),
        1
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn durable_transient_consumers_have_correct_identity_for_durable_request_and_explicit_roots() {
    use crate::injector::module::Module;
    struct Profile {
        tenant: Instance,
    }
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("profile-lifetimes");
    let mut tenant = factory("tenant", Scope::REQUEST, vec![], |_| Ok(Arc::new(7usize)));
    tenant.registration.durable = Some(true);
    let tenant = register_load_fixture(&module, tenant);
    let profile = register_load_fixture(
        &module,
        factory("profile", Scope::TRANSIENT, vec![dep("tenant")], |args| {
            Ok(Arc::new(Profile {
                tenant: args[0].clone().unwrap(),
            }))
        }),
    );
    let user = register_load_fixture(
        &module,
        factory("user", Scope::REQUEST, vec![dep("profile")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let settings = register_load_fixture(
        &module,
        factory("settings", Scope::DEFAULT, vec![dep("profile")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let parent = ContextId::new();
    let contexts = [ContextId::new(), ContextId::new()];
    for c in &contexts {
        let parent = parent.clone();
        c.set_parent_resolver(Some(Arc::new(move |_| parent.clone())));
    }
    let load = |w: &Arc<InstanceWrapper>, c: &ContextId| {
        block_on(injector.loadPerContext(w, &module, c))
            .unwrap()
            .downcast::<Profile>()
            .unwrap()
    };
    let x = load(&settings, &contexts[0]);
    let y = load(&settings, &contexts[1]);
    assert!(Arc::ptr_eq(&x, &y));
    let u1 = load(&user, &contexts[0]);
    let u2 = load(&user, &contexts[1]);
    let p1 = load(&profile, &contexts[0]);
    let p2 = load(&profile, &contexts[1]);
    let distinct = [&x, &u1, &u2, &p1, &p2];
    for (i, a) in distinct.iter().enumerate() {
        for b in distinct.iter().skip(i + 1) {
            assert!(!Arc::ptr_eq(a, b));
        }
    }
    for a in distinct {
        assert!(Arc::ptr_eq(&a.tenant, &x.tenant));
    }
    assert_eq!(tenant.getExistingInstancesByContextId(&parent).len(), 1);
    assert_eq!(profile.getExistingInstancesByContextId(&parent).len(), 1);
    assert_eq!(
        profile.getExistingInstancesByContextId(&contexts[0]).len(),
        2
    );
    assert_eq!(
        profile.getExistingInstancesByContextId(&contexts[1]).len(),
        2
    );
}

#[test]
fn native_metadata_apis_revalidate_sparse_optional_and_overridden_descriptors() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    struct Product(Mutex<Vec<(String, usize)>>);
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("native-metadata");
    let a = register_load_fixture(
        &module,
        factory("a", Scope::DEFAULT, vec![], |_| Ok(Arc::new(11usize))),
    );
    let b = register_load_fixture(
        &module,
        factory("b", Scope::DEFAULT, vec![], |_| Ok(Arc::new(22usize))),
    );
    let symbol = InjectionToken::Symbol(42);
    let symbol_wrapper = register_load_fixture(
        &module,
        NativeProvider::value(symbol.clone(), "symbol", Arc::new(33usize)),
    );
    let mut ctor = NativeConstructor::sync(
        vec![
            dep("a"),
            DependencySpec::optional(token("missing")),
            DependencySpec::required(symbol.clone()),
        ],
        |_| Ok(Arc::new(Product(Mutex::new(vec![])))),
    );
    for (key, spec) in [
        ("first", dep("b")),
        ("second", DependencySpec::required(symbol)),
        ("optional", DependencySpec::optional(token("missing"))),
    ] {
        ctor.properties.push(PropertyDependencySpec {
            key: key.into(),
            dependency: spec,
            setter: Arc::new(move |instance, value| {
                instance
                    .downcast_ref::<Product>()
                    .unwrap()
                    .0
                    .lock()
                    .unwrap()
                    .push((key.into(), number(value)));
                Ok(())
            }),
        });
    }
    let owner = register_load_fixture(
        &module,
        NativeProvider::new(ProviderRegistration::class::<Product>(
            "product",
            Scope::DEFAULT,
            None,
        ))
        .with_constructor(ctor),
    );
    owner.addCtorMetadata(2, a.clone());
    owner.addPropertiesMetadata("first", a.clone());
    for args in [
        block_on(injector.loadCtorMetadata(&owner, &module, &STATIC_CONTEXT, None)).unwrap(),
        block_on(injector.resolveConstructorParams(&owner, &module, &STATIC_CONTEXT, None))
            .unwrap(),
    ] {
        assert_eq!(number(args[0].clone()), 11);
        assert!(args[1].is_none());
        assert_eq!(number(args[2].clone()), 33);
    }
    for props in [
        block_on(injector.loadPropertiesMetadata(&owner, &module, &STATIC_CONTEXT, None)).unwrap(),
        block_on(injector.resolveProperties(&owner, &module, &STATIC_CONTEXT, None)).unwrap(),
    ] {
        let product: Instance = Arc::new(Product(Mutex::new(vec![])));
        injector.applyProperties(&product, props).unwrap();
        assert_eq!(
            *product.downcast_ref::<Product>().unwrap().0.lock().unwrap(),
            vec![("first".into(), 22), ("second".into(), 33)]
        );
    }
    let metadata = owner.getCtorMetadata();
    assert!(Arc::ptr_eq(metadata[0].as_ref().unwrap(), &a));
    assert!(metadata[1].is_none());
    assert!(Arc::ptr_eq(metadata[2].as_ref().unwrap(), &symbol_wrapper));
    let props = owner.getPropertiesMetadata();
    assert!(
        props
            .iter()
            .any(|p| p.key == "first" && Arc::ptr_eq(&p.wrapper, &b))
    );
    assert!(
        props
            .iter()
            .any(|p| p.key == "second" && Arc::ptr_eq(&p.wrapper, &symbol_wrapper))
    );
    assert!(!props.iter().any(|p| p.key == "optional"));
    assert!(owner.instance().is_none());
}

#[test]
fn explicit_dependency_descriptors_preserve_tokens_optionality_and_forward_ref_without_mutation() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("typed-descriptors");
    let specs = vec![
        DependencySpec::required(InjectionToken::of::<u8>()),
        DependencySpec::optional(token("alias")),
        DependencySpec::forwardRef::<u16>(InjectionToken::Symbol(7)),
    ];
    let class = class_fixture::<Root>(
        &module,
        "class",
        Scope::DEFAULT,
        None,
        specs.clone(),
        |_| unreachable!(),
    );
    let factory = register_load_fixture(
        &module,
        factory("factory", Scope::DEFAULT, specs.clone(), |_| unreachable!()),
    );
    let expected: Vec<_> = specs
        .iter()
        .map(|d| (d.token.clone(), d.optional, d.isForwardRef()))
        .collect();
    let describe = |deps: Vec<DependencySpec>| {
        deps.iter()
            .map(|d| (d.token.clone(), d.optional, d.isForwardRef()))
            .collect::<Vec<_>>()
    };
    assert_eq!(describe(injector.getClassDependencies(&class)), expected);
    assert_eq!(
        describe(injector.getFactoryProviderDependencies(&factory)),
        expected
    );
    assert_eq!(
        injector.reflectConstructorParams(&class),
        specs.iter().map(|d| d.token.clone()).collect::<Vec<_>>()
    );
    assert_eq!(injector.reflectOptionalParams(&class), vec![1]);
    for d in &specs {
        assert_eq!(injector.resolveParamToken(d), d.token);
    }
    let mut copy = injector.getClassDependencies(&class);
    copy[0].token = token("changed");
    copy[1].optional = false;
    assert_eq!(describe(injector.getClassDependencies(&class)), expected);
    assert_eq!(
        describe(class.native_constructor().unwrap().dependencies),
        expected
    );
}

#[test]
fn bootstrap_entry_points_construct_once_skip_scoped_and_preserve_registered_wrapper() {
    use crate::injector::{constants::STATIC_CONTEXT, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("bootstrap-entrypoints");
    let calls = Arc::new(AtomicUsize::new(0));
    let d = register_load_fixture(
        &module,
        factory("middleware", Scope::DEFAULT, vec![], {
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(7usize))
            }
        }),
    );
    for _ in 0..2 {
        block_on(injector.loadMiddleware(&d, &module)).unwrap();
    }
    assert_eq!(number(d.instance()), 7);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    injector.loadPrototype(&d);
    assert!(Arc::ptr_eq(
        &module.getProviderByKey(&token("middleware")).unwrap(),
        &d
    ));
    let i = register_load_fixture(
        &module,
        factory(
            "injectable",
            Scope::DEFAULT,
            vec![dep("middleware")],
            |args| Ok(args[0].clone().unwrap()),
        ),
    );
    block_on(injector.loadInjectable(&i, &module)).unwrap();
    assert!(Arc::ptr_eq(&i.instance().unwrap(), &d.instance().unwrap()));
    let scoped = register_load_fixture(
        &module,
        factory("scoped", Scope::REQUEST, vec![], |_| Ok(Arc::new(8usize))),
    );
    block_on(injector.loadMiddleware(&scoped, &module)).unwrap();
    block_on(injector.loadInjectable(&scoped, &module)).unwrap();
    assert!(scoped.instance().is_none());
    assert!(block_on(injector.loadInstance(&scoped, &module, &STATIC_CONTEXT, None)).is_err());
    let c = ContextId::new();
    assert_eq!(
        number(Some(
            block_on(injector.loadPerContext(&scoped, &module, &c)).unwrap()
        )),
        8
    );
    let absent = InstanceWrapper::new(InstanceWrapperMetadata::new(token("absent"), "absent"));
    assert!(block_on(injector.loadInstance(&absent, &module, &STATIC_CONTEXT, None)).is_err());
}

#[test]
fn instantiate_class_and_async_factory_use_native_decorator_and_custom_class_token() {
    use crate::injector::{constants::STATIC_CONTEXT, container::ContextOptions, module::Module};
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    struct Class(usize);
    let calls = Arc::new(AtomicUsize::new(0));
    let container = Arc::new(NestContainer::new(
        None,
        ContextOptions::default().withInstanceDecorator(Arc::new({
            let calls = calls.clone();
            move |v| {
                calls.fetch_add(1, Ordering::SeqCst);
                if let Some(v) = v.downcast_ref::<Class>() {
                    Ok(Arc::new(Class(v.0 + 1)))
                } else {
                    Ok(v)
                }
            }
        })),
    ));
    let injector = Injector::new(container);
    let module = Module::new::<Root>("custom-class");
    let w = register_load_fixture(
        &module,
        NativeProvider::new(ProviderRegistration::custom(
            token("custom-class"),
            "custom-class",
            Provider::Class {
                metatype: Metatype::Class {
                    type_id: std::any::TypeId::of::<Class>(),
                    prototype: None,
                },
                scope: Scope::DEFAULT,
                durable: None,
            },
        ))
        .with_constructor(NativeConstructor::sync(vec![], |_| Ok(Arc::new(Class(6))))),
    );
    assert_eq!(
        block_on(injector.instantiateClass(&w, vec![]))
            .unwrap()
            .downcast::<Class>()
            .unwrap()
            .0,
        7
    );
    let c = ContextId::new();
    let value = block_on(injector.loadPerContext(&w, &module, &c)).unwrap();
    assert_eq!(value.downcast_ref::<Class>().unwrap().0, 7);
    assert!(Arc::ptr_eq(&value, &w.instance().unwrap()));
    let second_context = ContextId::new();
    assert!(Arc::ptr_eq(
        &value,
        &block_on(injector.loadPerContext(&w, &module, &second_context)).unwrap()
    ));
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut f = factory("async", Scope::DEFAULT, vec![], |_| unreachable!());
    f.constructor.as_mut().unwrap().factory = Arc::new({
        let ready = ready.clone();
        move |_| {
            let ready = ready.clone();
            Box::pin(poll_fn(move |_| {
                if ready.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(Arc::new(9usize) as Instance))
                } else {
                    Poll::Pending
                }
            }))
        }
    });
    let f = register_load_fixture(&module, f);
    let mut pending = injector.loadInstance(&f, &module, &STATIC_CONTEXT, None);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    ready.store(true, Ordering::SeqCst);
    assert!(
        matches!(pending.as_mut().poll(&mut cx), Poll::Ready(Ok(v)) if v.downcast_ref::<usize>()==Some(&9))
    );
    let cached = f.instance().unwrap();
    assert!(Arc::ptr_eq(
        &cached,
        &block_on(injector.loadPerContext(&f, &module, &second_context)).unwrap()
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[test]
fn exact_pending_signal_edges_are_isolated_across_request_and_transient_inquirer_slots() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("exact-settlement-edges");
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut target = factory("target", Scope::REQUEST, vec![], |_| unreachable!());
    target.constructor.as_mut().unwrap().factory = Arc::new({
        let ready = ready.clone();
        move |_| {
            let ready = ready.clone();
            Box::pin(poll_fn(move |_| {
                if ready.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(Arc::new(3usize) as Instance))
                } else {
                    Poll::Pending
                }
            }))
        }
    });
    let target = register_load_fixture(&module, target);
    let parent = register_load_fixture(
        &module,
        factory("parent", Scope::TRANSIENT, vec![dep("target")], |args| {
            Ok(args[0].clone().unwrap())
        }),
    );
    let other = register_load_fixture(
        &module,
        factory("other", Scope::REQUEST, vec![], |_| Ok(Arc::new(4usize))),
    );
    let ctx1 = ContextId::new();
    let ctx2 = ContextId::new();
    let mut f1 = injector.loadInstance(&parent, &module, &ctx1, Some(parent.clone()));
    let mut f2 = injector.loadInstance(&parent, &module, &ctx2, Some(other.clone()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(f1.as_mut().poll(&mut cx).is_pending());
    assert!(f2.as_mut().poll(&mut cx).is_pending());
    let signal = |w: &Arc<InstanceWrapper>, ctx: &ContextId, id: Option<String>| {
        w.lookup(ctx, id.as_deref())
            .unwrap()
            .lock()
            .unwrap()
            .settlementSignal
            .clone()
            .unwrap()
    };
    let p1 = signal(&parent, &ctx1, Some(parent.runtime_inquirer_id()));
    let p2 = signal(&parent, &ctx2, Some(other.runtime_inquirer_id()));
    let d1 = signal(&target, &ctx1, None);
    let d2 = signal(&target, &ctx2, None);
    let id = |s: &Arc<crate::injector::settlement_signal::SettlementSignal>| {
        format!("{:p}", Arc::as_ptr(s))
    };
    assert!(p1.isCycle(&id(&d1)));
    assert!(!p1.isCycle(&id(&d2)));
    assert!(p2.isCycle(&id(&d2)));
    assert!(!p2.isCycle(&id(&d1)));
    ready.store(true, Ordering::SeqCst);
    for f in [&mut f1, &mut f2] {
        assert!(matches!(f.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    }
    assert!(!p1.isCycle(&id(&d1)));
    assert!(!p2.isCycle(&id(&d2)));
}

#[test]
fn nested_detach_during_child_prototype_allocation_cleans_exact_chain() {
    use crate::injector::module::Module;
    struct Leaf;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("late-detached-child");
    let parent = register_load_fixture(
        &module,
        factory("parent", Scope::REQUEST, vec![], |_| Ok(Arc::new(1usize))),
    );
    let other = register_load_fixture(
        &module,
        factory("other", Scope::REQUEST, vec![], |_| Ok(Arc::new(2usize))),
    );
    let detach = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registration = ProviderRegistration::class::<Leaf>("leaf", Scope::TRANSIENT, None);
    if let Provider::Class {
        metatype: Metatype::Class { prototype, .. },
        ..
    } = &mut registration.provider
    {
        *prototype = Some(Arc::new({
            let detach = detach.clone();
            let parent = Arc::downgrade(&parent);
            move || {
                if detach.load(Ordering::SeqCst) {
                    parent.upgrade().unwrap().detachFromDependencies();
                }
                Arc::new(Leaf)
            }
        }));
    }
    let leaf = register_load_fixture(
        &module,
        NativeProvider::new(registration)
            .with_constructor(NativeConstructor::sync(vec![], |_| Ok(Arc::new(Leaf)))),
    );
    let mid = register_load_fixture(
        &module,
        factory(
            "mid",
            Scope::TRANSIENT,
            vec![DependencySpec::required(InjectionToken::of::<Leaf>())],
            |args| Ok(args[0].clone().unwrap()),
        ),
    );
    parent.addCtorMetadata(0, mid.clone());
    let ctx = ContextId::new();
    let retained =
        block_on(injector.loadInstance(&mid, &module, &ctx, Some(other.clone()))).unwrap();
    assert_eq!(leaf.getExistingInstancesByContextId(&ctx).len(), 1);
    detach.store(true, Ordering::SeqCst);
    assert!(
        block_on(injector.loadInstance(&mid, &module, &ctx, Some(parent.clone())))
            .err()
            .unwrap()
            .contains("detached")
    );
    assert!(parent.isDetached());
    assert_eq!(
        leaf.getExistingInstancesByContextId(&ctx).len(),
        1,
        "late child slot leaked"
    );
    assert_eq!(mid.getExistingInstancesByContextId(&ctx).len(), 1);
    assert!(Arc::ptr_eq(
        &retained,
        &block_on(injector.loadInstance(&mid, &module, &ctx, Some(other))).unwrap()
    ));
}

#[test]
fn durable_deferred_dependents_across_contexts_and_injectors_observe_one_failed_generation() {
    use crate::injector::module::Module;
    use std::{
        future::poll_fn,
        task::{Context, Poll, Waker},
    };
    struct Top(Arc<ForwardRef<DeferredOwner>>);
    let container = Arc::new(NestContainer::default());
    let first = Injector::new(container.clone());
    let other = Injector::new(container);
    let module = Module::new::<Root>("durable-cross-context-barriers");
    let owners = Arc::new(AtomicUsize::new(0));
    let a = class_fixture::<DeferredOwner>(
        &module,
        "a",
        Scope::REQUEST,
        Some(true),
        vec![forward_target()],
        {
            let owners = owners.clone();
            move |args| {
                owners.fetch_add(1, Ordering::SeqCst);
                deferred_owner(args)
            }
        },
    );
    let b = class_fixture::<DeferredTarget>(
        &module,
        "b",
        Scope::REQUEST,
        Some(true),
        vec![],
        |_| unreachable!(),
    );
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    b.set_native_constructor(NativeConstructor {
        dependencies: vec![],
        properties: vec![],
        factory: Arc::new({
            let fail = fail.clone();
            let attempts = attempts.clone();
            move |_| {
                let fail = fail.clone();
                let i = attempts.fetch_add(1, Ordering::SeqCst);
                Box::pin(poll_fn(move |_| {
                    if i > 0 {
                        Poll::Ready(Ok(Arc::new(DeferredTarget(None)) as Instance))
                    } else if fail.load(Ordering::SeqCst) {
                        Poll::Ready(Err("exact tenant failure".into()))
                    } else {
                        Poll::Pending
                    }
                }))
            }
        }),
    });
    let strong = register_load_fixture(
        &module,
        factory(
            "strong",
            Scope::DEFAULT,
            vec![DependencySpec::required(
                InjectionToken::of::<DeferredOwner>(),
            )],
            |args| Ok(args[0].clone().unwrap()),
        ),
    );
    let deferred = class_fixture::<Top>(
        &module,
        "top",
        Scope::DEFAULT,
        None,
        vec![DependencySpec::forwardRef::<DeferredOwner>(
            InjectionToken::of::<DeferredOwner>(),
        )],
        |args| {
            Ok(Arc::new(Top(args[0]
                .clone()
                .unwrap()
                .downcast::<ForwardRef<DeferredOwner>>()
                .unwrap())))
        },
    );
    let tenant = ContextId::new();
    let contexts = [
        ContextId::new(),
        ContextId::new(),
        ContextId::new(),
        ContextId::new(),
    ];
    for ctx in &contexts {
        let tenant = tenant.clone();
        ctx.set_parent_resolver(Some(Arc::new(move |_| tenant.clone())));
    }
    let mut f1 = first.loadInstance(&a, &module, &contexts[0], None);
    let mut f2 = first.loadInstance(&strong, &module, &contexts[1], None);
    let mut f3 = other.loadInstance(&deferred, &module, &contexts[2], None);
    let mut cx = Context::from_waker(Waker::noop());
    for f in [&mut f1, &mut f2, &mut f3] {
        assert!(f.as_mut().poll(&mut cx).is_pending());
    }
    let mut w1 = Box::pin(first.waitForContextDeferredLoads(&contexts[0]));
    let mut w2 = Box::pin(first.waitForContextDeferredLoads(&contexts[1]));
    let mut w3 = Box::pin(other.waitForContextDeferredLoads(&contexts[2]));
    for w in [&mut w1, &mut w2] {
        assert!(w.as_mut().poll(&mut cx).is_pending());
    }
    assert!(w3.as_mut().poll(&mut cx).is_pending());
    assert!(block_on(other.waitForContextDeferredLoads(&contexts[1])).is_ok());
    fail.store(true, Ordering::SeqCst);
    for f in [&mut f1, &mut f2, &mut f3] {
        assert!(
            matches!(f.as_mut().poll(&mut cx),Poll::Ready(Err(e)) if e=="exact tenant failure")
        );
    }
    for w in [&mut w1, &mut w2] {
        assert!(
            matches!(w.as_mut().poll(&mut cx),Poll::Ready(Err(e)) if e=="exact tenant failure")
        );
    }
    assert!(matches!(w3.as_mut().poll(&mut cx),Poll::Ready(Err(e)) if e=="exact tenant failure"));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    for w in [&a, &b, &strong, &deferred] {
        assert!(
            w.getExistingInstancesByContextId(&tenant).is_empty(),
            "failed generation retained: {}",
            w.name
        );
    }
    let v = block_on(other.loadInstance(&deferred, &module, &contexts[3], None))
        .unwrap()
        .downcast::<Top>()
        .unwrap();
    assert!(v.0.get().unwrap().0.get().is_ok());
    assert_eq!(owners.load(Ordering::SeqCst), 2);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(block_on(other.waitForContextDeferredLoads(&contexts[3])).is_ok());
}

#[test]
fn symbol_property_edges_do_not_collide_with_labels_or_other_symbols() {
    use crate::injector::{injector::InjectorDependencyContext, module::Module};
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("symbols");
    let make = |name: &str| register_load_fixture(
        &module, factory(name, Scope::DEFAULT, vec![], |_| unreachable!()),
    );
    let consumer = make("consumer");
    let a = make("a");
    let b = make("b");
    let key = InjectorDependencyContext { key: Some("field".into()), ..Default::default() };
    for spec in [dep("a"),dep("b").withPropertySymbol(1),dep("a").withPropertySymbol(2)] {
        injector.resolveComponentWrapper(&module,&consumer,&spec,&key).unwrap().unwrap();
    }
    let items = consumer.getPropertiesMetadata();
    assert_eq!(items.len(),3);
    assert!(Arc::ptr_eq(&items[0].wrapper,&a));
    assert!(Arc::ptr_eq(&items[1].wrapper,&b));
    assert_eq!(items[2].symbol,Some(2));
    let missing = DependencySpec::optional(token("missing")).withPropertySymbol(1);
    assert!(injector.resolveComponentWrapper(&module,&consumer,&missing,&key).unwrap().is_none());
    assert_eq!(consumer.getPropertiesMetadata().iter().map(|p|p.symbol).collect::<Vec<_>>(),[None,Some(2)]);
}

#[test]
fn skipped_request_provider_links_later_parameters_after_first_error() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("skip");
    let found = register_load_fixture(&module, factory("found",Scope::DEFAULT,vec![],|_|unreachable!()));
    let owner = register_load_fixture(&module, factory("owner",Scope::REQUEST,
        vec![dep("missing"),dep("found"),dep("later")], |_| unreachable!()));
    assert!(injector.prepare(&module,&owner).unwrap_err().contains("missing"));
    assert!(Arc::ptr_eq(owner.getCtorMetadata()[1].as_ref().unwrap(),&found));
}

#[test]
fn context_strategy_observes_static_provider_without_repartitioning_it() {
    use crate::injector::module::Module;
    let injector = Injector::new(Arc::new(NestContainer::default()));
    let module = Module::new::<Root>("strategy");
    let service = register_load_fixture(
        &module,
        factory("shared", Scope::DEFAULT, vec![], |_| Ok(Arc::new(4usize))),
    );
    let mut instances = Vec::new();
    for _ in 0..2 {
        let observed = Arc::new(AtomicUsize::new(0));
        let count = observed.clone();
        let request = ContextId::new();
        let parent = ContextId::new();
        request.set_strategy_resolver(Arc::new(move |host| {
            assert_eq!(host.token, token("shared"));
            assert!(!host.isTreeDurable);
            count.fetch_add(1, Ordering::SeqCst);
            parent.clone()
        }));
        instances.push(block_on(injector.loadInstance(&service, &module, &request, None)).unwrap());
        assert!(observed.load(Ordering::SeqCst) > 0);
    }
    assert!(Arc::ptr_eq(&instances[0], &instances[1]));
}
