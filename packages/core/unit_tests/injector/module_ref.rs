use crate::{
    ContextId, NestFactory, NestFactoryOptions,
    injector::{
        instance_wrapper::{DependencySpec, InjectionToken, Instance, NativeConstructor, Scope},
        module::ProviderRegistration,
        module_ref::{ModuleRef, ModuleRefGetOrResolveOpts},
    },
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
    unit_tests::support::executor::block_on,
};
use std::sync::Arc;
#[derive(Default)]
struct Root;
#[derive(Default)]
struct StaticDep;
#[derive(Default)]
struct RequestDep;
#[derive(Default)]
struct TransientDep;
struct Created(Arc<StaticDep>);
fn class<T: Default + Send + Sync + 'static>(scope: Scope) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::class::<T>(
        std::any::type_name::<T>(),
        scope,
        None,
    ))
    .with_constructor(NativeConstructor::sync(vec![], |_| {
        Ok(Arc::new(T::default()))
    }))
}
fn setup() -> (crate::NestApplicationContext, ModuleRef) {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers = vec![
        class::<StaticDep>(Scope::DEFAULT),
        class::<RequestDep>(Scope::REQUEST),
        class::<TransientDep>(Scope::TRANSIENT),
    ];
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        NestFactoryOptions::default(),
    ))
    .unwrap();
    let module = app
        .container()
        .getModuleByKey(&app.selectedModuleKey())
        .unwrap();
    let reference = ModuleRef::new(app.container(), &module);
    (app, reference)
}
#[test]
fn introspect_and_resolve_scopes() {
    let (_app, reference) = setup();
    let static_token = InjectionToken::of::<StaticDep>();
    let request = InjectionToken::of::<RequestDep>();
    let transient = InjectionToken::of::<TransientDep>();
    for (token, scope) in [
        (&static_token, Scope::DEFAULT),
        (&request, Scope::REQUEST),
        (&transient, Scope::TRANSIENT),
    ] {
        assert_eq!(reference.introspect(token).unwrap(), scope);
    }
    let opts = ModuleRefGetOrResolveOpts::default();
    let first = reference.get(&static_token, opts).unwrap().one().unwrap();
    let second = block_on(reference.resolve(&static_token, None, opts))
        .unwrap()
        .one()
        .unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert!(reference.get(&request, opts).is_err());
    for token in [request, transient] {
        let a = ContextId::new();
        let b = ContextId::new();
        let first = block_on(reference.resolve(&token, Some(a.clone()), opts))
            .unwrap()
            .one()
            .unwrap();
        let same = block_on(reference.resolve(&token, Some(a), opts))
            .unwrap()
            .one()
            .unwrap();
        let second = block_on(reference.resolve(&token, Some(b), opts))
            .unwrap()
            .one()
            .unwrap();
        assert!(Arc::ptr_eq(&first, &same));
        assert!(!Arc::ptr_eq(&first, &second));
    }
}
#[test]
fn create_request_scoped_root_without_context_when_dependencies_are_static() {
    let (_app, reference) = setup();
    let provider = NativeProvider::new(ProviderRegistration::class::<Created>(
        "Created",
        Scope::REQUEST,
        None,
    ))
    .with_constructor(NativeConstructor::sync(
        vec![DependencySpec::required(InjectionToken::of::<StaticDep>())],
        |args| {
            Ok(Arc::new(Created(
                args[0].clone().unwrap().downcast::<StaticDep>().unwrap(),
            )))
        },
    ));
    let first = block_on(reference.create(provider.clone(), None))
        .unwrap()
        .downcast::<Created>()
        .unwrap();
    let second = block_on(reference.create(provider, None))
        .unwrap()
        .downcast::<Created>()
        .unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&first.0, &second.0));
    assert!(
        reference
            .get(&InjectionToken::of::<Created>(), Default::default())
            .is_err()
    );
}
#[test]
fn create_rejects_request_dependency_without_context_and_preserves_scope_with_context() {
    let (_app, reference) = setup();
    struct WithRequest(Arc<RequestDep>);
    let provider = NativeProvider::new(ProviderRegistration::class::<WithRequest>(
        "WithRequest",
        Scope::REQUEST,
        None,
    ))
    .with_constructor(NativeConstructor::sync(
        vec![DependencySpec::required(InjectionToken::of::<RequestDep>())],
        |args| {
            Ok(Arc::new(WithRequest(
                args[0].clone().unwrap().downcast::<RequestDep>().unwrap(),
            )))
        },
    ));
    assert!(block_on(reference.create(provider.clone(), None)).is_err());
    let a = ContextId::new();
    let b = ContextId::new();
    let first = block_on(reference.create(provider.clone(), Some(a.clone())))
        .unwrap()
        .downcast::<WithRequest>()
        .unwrap();
    let same = block_on(reference.create(provider.clone(), Some(a)))
        .unwrap()
        .downcast::<WithRequest>()
        .unwrap();
    let other = block_on(reference.create(provider, Some(b)))
        .unwrap()
        .downcast::<WithRequest>()
        .unwrap();
    assert!(Arc::ptr_eq(&first.0, &same.0));
    assert!(!Arc::ptr_eq(&first.0, &other.0));
}
#[test]
fn missing_dependency_error_does_not_publish_temporary_provider() {
    let (_app, reference) = setup();
    let provider = NativeProvider::new(ProviderRegistration::class::<Created>(
        "Created",
        Scope::DEFAULT,
        None,
    ))
    .with_constructor(NativeConstructor::sync(
        vec![DependencySpec::required(InjectionToken::named("missing"))],
        |_| -> Result<Instance, String> { panic!("must not construct") },
    ));
    assert!(block_on(reference.create(provider, None)).is_err());
    assert!(
        reference
            .get(&InjectionToken::of::<Created>(), Default::default())
            .is_err()
    );
}

// CP30: exact native ModuleRef behavior rather than reflection/mock call counts.
use crate::injector::{
    constants::STATIC_CONTEXT,
    container::{ContextOptions, NestContainer},
    instance_wrapper::{InstanceWrapper, PropertyDependencySpec},
    module::Module,
};
use crate::scanner::DependenciesScanner;
use std::{
    future::{Future, poll_fn},
    sync::Mutex,
    task::{Context, Poll, Waker},
};

fn scan_with(
    providers: Vec<NativeProvider>,
    options: ContextOptions,
) -> (Arc<NestContainer>, Arc<Module>, ModuleRef) {
    let container = Arc::new(NestContainer::new(None, options));
    let mut metadata = ModuleMetadata::new::<Root>("ModuleRefFixture");
    metadata.providers = providers;
    let module = block_on(
        DependenciesScanner::new(container.clone())
            .scan(&ModuleDefinition::static_module(metadata), &[]),
    )
    .unwrap();
    let reference = ModuleRef::new(&container, &module);
    (container, module, reference)
}
fn typed<T: Send + Sync + 'static>(scope: Scope, constructor: NativeConstructor) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::class::<T>(
        std::any::type_name::<T>(),
        scope,
        None,
    ))
    .with_constructor(constructor)
}
fn required<T: 'static>() -> DependencySpec {
    DependencySpec::required(InjectionToken::of::<T>())
}
fn wrapper<T: 'static>(module: &Module) -> Arc<InstanceWrapper> {
    module.getProviderByKey(&InjectionToken::of::<T>()).unwrap()
}
fn arg<T: Send + Sync + 'static>(args: &[Option<Instance>], i: usize) -> Arc<T> {
    args[i].clone().unwrap().downcast::<T>().unwrap()
}
struct NestedTransient;
struct OuterTransient(Arc<NestedTransient>);
struct Product {
    dep: Mutex<Option<Arc<OuterTransient>>>,
}
fn nested_transients() -> Vec<NativeProvider> {
    vec![
        typed::<NestedTransient>(
            Scope::TRANSIENT,
            NativeConstructor::sync(vec![], |_| Ok(Arc::new(NestedTransient))),
        ),
        typed::<OuterTransient>(
            Scope::TRANSIENT,
            NativeConstructor::sync(vec![required::<NestedTransient>()], |args| {
                Ok(Arc::new(OuterTransient(arg(&args, 0))))
            }),
        ),
    ]
}
fn product_with_property(spec: DependencySpec) -> NativeConstructor {
    let mut ctor = NativeConstructor::sync(vec![], |_| {
        Ok(Arc::new(Product {
            dep: Mutex::new(None),
        }))
    });
    ctor.properties.push(PropertyDependencySpec {
        key: "dep".into(),
        dependency: spec,
        setter: Arc::new(|instance, value| {
            *instance
                .downcast_ref::<Product>()
                .unwrap()
                .dep
                .lock()
                .unwrap() = Some(value.unwrap().downcast::<OuterTransient>().unwrap());
            Ok(())
        }),
    });
    ctor
}
fn assert_empty_transients(module: &Module, context: &ContextId) {
    for w in [
        wrapper::<NestedTransient>(module),
        wrapper::<OuterTransient>(module),
    ] {
        assert!(
            w.getExistingInstancesByContextId(context)
                .into_iter()
                .all(|slot| {
                    let slot = slot.lock().unwrap();
                    !slot.isConstructorCalled && !slot.isPending && slot.instance.is_none()
                })
        );
        assert!(w.getStaticTransientInstances().is_empty());
    }
}
#[test]
fn create_constructor_and_property_transients_are_fresh_and_detached() {
    let (_container, module, reference) = scan_with(nested_transients(), Default::default());
    let ctor = NativeConstructor::sync(vec![required::<OuterTransient>()], |args| {
        Ok(Arc::new(Product {
            dep: Mutex::new(Some(arg(&args, 0))),
        }))
    });
    for constructor in [ctor, product_with_property(required::<OuterTransient>())] {
        let provider = typed::<Product>(Scope::DEFAULT, constructor);
        let a = block_on(reference.create(provider.clone(), None))
            .unwrap()
            .downcast::<Product>()
            .unwrap();
        let b = block_on(reference.create(provider, None))
            .unwrap()
            .downcast::<Product>()
            .unwrap();
        let a = a.dep.lock().unwrap().clone().unwrap();
        let b = b.dep.lock().unwrap().clone().unwrap();
        assert!(!Arc::ptr_eq(&a, &b));
        assert!(!Arc::ptr_eq(&a.0, &b.0));
        assert_empty_transients(&module, &STATIC_CONTEXT);
        assert!(
            !wrapper::<OuterTransient>(&module)
                .getDependents()
                .iter()
                .any(|w| w.token == InjectionToken::of::<Product>())
        );
    }
}
#[test]
fn create_resolves_two_constructor_dependencies_and_releases_tree_parent() {
    struct Two(Arc<StaticDep>, Arc<Root>);
    let (_container, module, reference) =
        scan_with(vec![class::<StaticDep>(Scope::DEFAULT)], Default::default());
    let provider = typed::<Two>(
        Scope::DEFAULT,
        NativeConstructor::sync(vec![required::<StaticDep>(), required::<Root>()], |args| {
            Ok(Arc::new(Two(arg(&args, 0), arg(&args, 1))))
        }),
    );
    let value = block_on(reference.create(provider, None))
        .unwrap()
        .downcast::<Two>()
        .unwrap();
    let singleton = wrapper::<StaticDep>(&module);
    assert!(Arc::ptr_eq(
        &value.0,
        &singleton
            .instance()
            .unwrap()
            .downcast::<StaticDep>()
            .unwrap()
    ));
    assert!(Arc::ptr_eq(
        &value.1,
        &wrapper::<Root>(&module)
            .instance()
            .unwrap()
            .downcast::<Root>()
            .unwrap()
    ));
    assert!(singleton.getDependents().is_empty());
    let missing = typed::<Two>(
        Scope::DEFAULT,
        NativeConstructor::sync(
            vec![
                required::<StaticDep>(),
                DependencySpec::required(InjectionToken::named("unregistered")),
            ],
            |_| panic!("must not construct"),
        ),
    );
    assert!(
        block_on(reference.create(missing, None))
            .err()
            .unwrap()
            .contains("unregistered")
    );
    assert!(singleton.getDependents().is_empty());
}
#[test]
fn create_missing_constructor_or_property_does_not_retain_transients() {
    let (_container, module, reference) = scan_with(nested_transients(), Default::default());
    let missing = DependencySpec::required(InjectionToken::named("unregistered"));
    let ctor = NativeConstructor::sync(vec![required::<OuterTransient>(), missing.clone()], |_| {
        panic!("must not construct")
    });
    let mut property = product_with_property(required::<OuterTransient>());
    property.properties.push(PropertyDependencySpec {
        key: "missing".into(),
        dependency: missing,
        setter: Arc::new(|_, _| panic!("must not assign")),
    });
    for constructor in [ctor, property] {
        assert!(
            block_on(reference.create(typed::<Product>(Scope::DEFAULT, constructor), None))
                .is_err()
        );
        assert_empty_transients(&module, &STATIC_CONTEXT);
    }
}
#[test]
fn create_failure_and_cancel_remove_inflight_transient_slots_and_parents() {
    struct Failing;
    let mut providers = nested_transients();
    providers.push(typed::<Failing>(
        Scope::REQUEST,
        NativeConstructor::sync(vec![], |_| Err("failing request".into())),
    ));
    let (_container, module, reference) = scan_with(providers, Default::default());
    let ctor = NativeConstructor::sync(
        vec![required::<OuterTransient>(), required::<Failing>()],
        |_| panic!("must not construct"),
    );
    let context = ContextId::new();
    assert!(
        block_on(reference.create(
            typed::<Product>(Scope::DEFAULT, ctor),
            Some(context.clone())
        ))
        .err()
        .unwrap()
        .contains("failing request")
    );
    assert_empty_transients(&module, &context);
    // Observe the actual temporary parent while construction is suspended.
    let ctor = NativeConstructor {
        dependencies: vec![required::<OuterTransient>()],
        properties: vec![],
        factory: Arc::new(|_| Box::pin(std::future::pending())),
    };
    let mut future = Box::pin(reference.create(
        typed::<Product>(Scope::DEFAULT, ctor),
        Some(context.clone()),
    ));
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let parents = wrapper::<OuterTransient>(&module).getDependents();
    let parent = parents
        .into_iter()
        .find(|w| w.token == InjectionToken::of::<Product>())
        .unwrap();
    assert!(!parent.isDetached());
    drop(future);
    assert!(parent.isDetached());
    assert!(
        !wrapper::<OuterTransient>(&module)
            .getDependents()
            .iter()
            .any(|w| Arc::ptr_eq(w, &parent))
    );
    assert_empty_transients(&module, &context);
}
#[test]
fn create_nested_transient_failure_constructor_and_property_paths() {
    struct Failing;
    struct Host;
    for property in [false, true] {
        let mut providers = nested_transients();
        providers.push(typed::<Failing>(
            Scope::REQUEST,
            NativeConstructor::sync(vec![], |_| Err("nested failing".into())),
        ));
        let mut host = if property {
            NativeConstructor::sync(vec![], |_| Ok(Arc::new(Host)))
        } else {
            NativeConstructor::sync(
                vec![required::<OuterTransient>(), required::<Failing>()],
                |_| panic!("must not construct"),
            )
        };
        if property {
            for (key, dependency) in [
                ("dep", required::<OuterTransient>()),
                ("failing", required::<Failing>()),
            ] {
                host.properties.push(PropertyDependencySpec {
                    key: key.into(),
                    dependency,
                    setter: Arc::new(|_, _| Ok(())),
                });
            }
        }
        providers.push(typed::<Host>(Scope::TRANSIENT, host));
        let (_container, module, reference) = scan_with(providers, Default::default());
        for _ in 0..2 {
            let context = ContextId::new();
            let root = typed::<Product>(
                Scope::DEFAULT,
                NativeConstructor::sync(vec![required::<Host>()], |_| panic!("must not construct")),
            );
            assert!(
                block_on(reference.create(root, Some(context.clone())))
                    .err()
                    .unwrap()
                    .contains("nested failing")
            );
            assert_empty_transients(&module, &context);
            assert!(
                wrapper::<Host>(&module)
                    .getExistingInstancesByContextId(&context)
                    .is_empty()
            );
        }
    }
}
struct PropertyRequest(Mutex<Option<Arc<RequestDep>>>);
fn request_property_ctor() -> NativeConstructor {
    let mut ctor =
        NativeConstructor::sync(vec![], |_| Ok(Arc::new(PropertyRequest(Mutex::new(None)))));
    ctor.properties.push(PropertyDependencySpec {
        key: "request".into(),
        dependency: required::<RequestDep>(),
        setter: Arc::new(|instance, value| {
            *instance
                .downcast_ref::<PropertyRequest>()
                .unwrap()
                .0
                .lock()
                .unwrap() = Some(value.unwrap().downcast().unwrap());
            Ok(())
        }),
    });
    ctor
}
#[test]
fn create_request_property_rejects_static_and_preserves_context_identity() {
    let (_container, _module, reference) = scan_with(
        vec![class::<RequestDep>(Scope::REQUEST)],
        Default::default(),
    );
    let provider = typed::<PropertyRequest>(Scope::DEFAULT, request_property_ctor());
    for context in [None, Some(STATIC_CONTEXT.clone())] {
        assert_eq!(
            block_on(reference.create(provider.clone(), context))
                .err()
                .unwrap(),
            crate::errors::exceptions::RequestScopedCreateException::new(std::any::type_name::<
                PropertyRequest,
            >())
            .to_string()
        );
    }
    let a = ContextId::new();
    let resolve = |context: ContextId| {
        block_on(reference.create(provider.clone(), Some(context)))
            .unwrap()
            .downcast::<PropertyRequest>()
            .unwrap()
            .0
            .lock()
            .unwrap()
            .clone()
            .unwrap()
    };
    assert!(Arc::ptr_eq(&resolve(a.clone()), &resolve(a.clone())));
    assert!(!Arc::ptr_eq(&resolve(a), &resolve(ContextId::new())));
}
#[test]
fn create_nested_request_property_respects_scope_and_static_root_properties() {
    struct Nested(Arc<PropertyRequest>);
    let (_container, _module, reference) = scan_with(
        vec![
            class::<RequestDep>(Scope::REQUEST),
            typed::<PropertyRequest>(Scope::DEFAULT, request_property_ctor()),
            class::<StaticDep>(Scope::DEFAULT),
        ],
        Default::default(),
    );
    let provider = typed::<Nested>(
        Scope::DEFAULT,
        NativeConstructor::sync(vec![required::<PropertyRequest>()], |args| {
            Ok(Arc::new(Nested(arg(&args, 0))))
        }),
    );
    assert!(block_on(reference.create(provider.clone(), None)).is_err());
    let instance = block_on(reference.create(provider, Some(ContextId::new())))
        .unwrap()
        .downcast::<Nested>()
        .unwrap();
    assert!(instance.0.0.lock().unwrap().is_some());
    struct StaticProperties(Arc<StaticDep>, Mutex<Option<Arc<StaticDep>>>);
    let mut ctor = NativeConstructor::sync(vec![required::<StaticDep>()], |args| {
        Ok(Arc::new(StaticProperties(arg(&args, 0), Mutex::new(None))))
    });
    ctor.properties.push(PropertyDependencySpec {
        key: "static".into(),
        dependency: required::<StaticDep>(),
        setter: Arc::new(|instance, value| {
            *instance
                .downcast_ref::<StaticProperties>()
                .unwrap()
                .1
                .lock()
                .unwrap() = Some(value.unwrap().downcast().unwrap());
            Ok(())
        }),
    });
    let created = block_on(reference.create(typed::<StaticProperties>(Scope::REQUEST, ctor), None))
        .unwrap()
        .downcast::<StaticProperties>()
        .unwrap();
    assert!(Arc::ptr_eq(
        &created.0,
        created.1.lock().unwrap().as_ref().unwrap()
    ));
}
#[test]
fn register_request_routes_payload_to_exact_context() {
    let (_container, _module, reference) = scan_with(vec![], Default::default());
    let a = ContextId::new();
    let b = ContextId::new();
    let value: Instance = Arc::new(String::from("payload"));
    reference
        .registerRequestByContextId(value.clone(), &a)
        .unwrap();
    let token = InjectionToken::named(crate::router::REQUEST);
    let opts = ModuleRefGetOrResolveOpts {
        strict: false,
        each: false,
    };
    let resolved = block_on(reference.resolve(&token, Some(a), opts))
        .unwrap()
        .one()
        .unwrap();
    assert!(Arc::ptr_eq(&resolved, &value));
    assert!(block_on(reference.resolve(&token, Some(b), opts)).is_err());
}
#[test]
fn temporary_create_has_unique_nongraph_id_and_does_not_register_root() {
    let (_container, module, reference) = scan_with(
        vec![],
        ContextOptions {
            snapshot: true,
            ..Default::default()
        },
    );
    let provider = typed::<Product>(
        Scope::DEFAULT,
        NativeConstructor::sync(vec![], |_| {
            Ok(Arc::new(Product {
                dep: Mutex::new(None),
            }))
        }),
    );
    let a = module.createTemporaryWrapper(&provider.registration);
    let b = module.createTemporaryWrapper(&provider.registration);
    assert_ne!(a.id(), b.id());
    // Native random_id format is independent of UuidFactory's deterministic mode.
    for id in [a.id(), b.id()] {
        assert_eq!(id.len(), 21);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
    }
    let before = module.providers().len();
    for _ in 0..8 {
        assert!(
            block_on(reference.create(provider.clone(), None))
                .unwrap()
                .is::<Product>()
        );
    }
    assert_eq!(module.providers().len(), before);
    assert!(!module.hasProvider(&InjectionToken::of::<Product>()));
}
#[test]
fn removed_module_reference_rejects_even_when_old_module_is_retained() {
    let (container, module, reference) =
        scan_with(vec![class::<StaticDep>(Scope::DEFAULT)], Default::default());
    container.removeModules(std::slice::from_ref(&module));
    let token = InjectionToken::of::<StaticDep>();
    let opts = ModuleRefGetOrResolveOpts {
        strict: false,
        each: false,
    };
    assert!(reference.get(&token, opts).is_err());
    assert!(block_on(reference.resolve(&token, None, opts)).is_err());
    assert!(reference.introspect(&token).is_err());
    assert!(block_on(reference.create(class::<StaticDep>(Scope::DEFAULT), None)).is_err());
}
#[test]
fn create_holds_owner_registration_during_async_constructor() {
    let (container, module, reference) = scan_with(vec![], Default::default());
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ctor = NativeConstructor {
        dependencies: vec![],
        properties: vec![],
        factory: Arc::new({
            let ready = ready.clone();
            move |_| {
                let ready = ready.clone();
                Box::pin(poll_fn(move |_| {
                    if ready.load(std::sync::atomic::Ordering::Acquire) {
                        Poll::Ready(Ok(Arc::new(Product {
                            dep: Mutex::new(None),
                        }) as Instance))
                    } else {
                        Poll::Pending
                    }
                }))
            }
        }),
    };
    let mut future = Box::pin(reference.create(typed::<Product>(Scope::DEFAULT, ctor), None));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(future.as_mut().poll(&mut cx).is_pending());
    assert!(
        container
            .try_remove_modules(std::slice::from_ref(&module))
            .is_err()
    );
    ready.store(true, std::sync::atomic::Ordering::Release);
    assert!(matches!(future.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    container.try_remove_modules(&[module]).unwrap();
    assert!(block_on(reference.create(class::<StaticDep>(Scope::DEFAULT), None)).is_err());
}
