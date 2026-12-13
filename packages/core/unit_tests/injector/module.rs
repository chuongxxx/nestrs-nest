use crate::injector::instance_wrapper::{InjectionToken, Provider, Scope};
use crate::injector::module::{Module, ProviderRegistration};
use std::sync::Arc;
struct App;
struct Imported;
struct Service;
struct Controller;
#[test]
fn registration_exports_and_identity() {
    let a = Module::new::<App>("App");
    let i = Module::new::<Imported>("Imported");
    a.addImport(i.clone());
    a.addImport(i.clone());
    assert_eq!(a.imports().len(), 1);
    let t = a.addProvider(ProviderRegistration::class::<Service>(
        "Service",
        Scope::REQUEST,
        None,
    ));
    let wrapper = a.getProviderByKey(&t).unwrap();
    a.addProvider(ProviderRegistration::class::<Service>(
        "Service",
        Scope::REQUEST,
        None,
    ));
    assert!(Arc::ptr_eq(&wrapper, &a.getProviderByKey(&t).unwrap()));
    a.addExportedProviderOrModule(&t).unwrap();
    a.addExportedProviderOrModule(i.metatype()).unwrap();
    assert_eq!(a.exports().len(), 2);
    assert!(
        a.addExportedProviderOrModule(&InjectionToken::named("missing"))
            .is_err()
    );
    a.addController(ProviderRegistration::class::<Controller>(
        "Controller",
        Scope::DEFAULT,
        None,
    ));
    assert!(
        a.controller_id(&InjectionToken::of::<Controller>())
            .is_some()
    );
}
#[test]
fn custom_value_alias_factory_and_override() {
    let a = Module::new::<App>("App");
    let t = InjectionToken::named("value");
    let alias = InjectionToken::named("alias");
    let f = InjectionToken::named("factory");
    a.addProvider(ProviderRegistration::custom(
        t.clone(),
        "value",
        Provider::Value(Arc::new(1u32)),
    ));
    a.addProvider(ProviderRegistration::custom(
        alias.clone(),
        "alias",
        Provider::Existing(t.clone()),
    ));
    a.addProvider(ProviderRegistration::custom(
        f.clone(),
        "factory",
        Provider::Factory {
            inject: vec![t.clone()],
        },
    ));
    assert!(a.getProviderByKey(&alias).unwrap().isAlias());
    assert!(a.getProviderByKey(&f).unwrap().isFactory());
    assert!(!a.getNonAliasProviders().iter().any(|(k, _)| k == &alias));
    assert!(a.replace(&t, Provider::Value(Arc::new(2u32)), true));
    assert_eq!(
        *a.getProviderByKey(&t)
            .unwrap()
            .instance()
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        2
    );
}
#[test]
fn entry_provider_and_injectable_binding() {
    let a = Module::new::<App>("App");
    let mut p = ProviderRegistration::class::<Service>("Service", Scope::DEFAULT, None);
    p.entry = true;
    let t = a.addProvider(p);
    assert_eq!(a.entryProviders().len(), 1);
    let enhancer = a.addInjectable(
        ProviderRegistration::class::<Controller>("Enhancer", Scope::DEFAULT, None),
        Some(&t),
    );
    assert!(Arc::ptr_eq(
        &enhancer,
        &a.getProviderByKey(&t).unwrap().getEnhancersMetadata()[0]
    ));
}

#[test]
fn temporary_wrappers_have_fresh_ids_and_are_not_registered() {
    let module = Module::new::<App>("App");
    let registration = ProviderRegistration::class::<Service>("Service", Scope::TRANSIENT, None);
    let first = module.createTemporaryWrapper(&registration);
    let second = module.createTemporaryWrapper(&registration);
    assert_ne!(first.id(), second.id());
    assert_eq!(first.scope(), Scope::TRANSIENT);
    assert_eq!(first.host_name(), "App");
    assert!(module.getProviderByKey(&registration.token).is_none());
}

#[test]
fn controller_registration_preserves_request_scope_and_durable_metadata() {
    use crate::injector::{constants::STATIC_CONTEXT, module::HostCollection};
    let module = Module::new::<App>("App");
    let registration =
        ProviderRegistration::class::<Controller>("Controller", Scope::REQUEST, Some(true));
    let token = registration.token.clone();
    module.addController(registration);
    let wrapper = module
        .getWrapper(&token, HostCollection::Controllers)
        .unwrap();
    assert_eq!(wrapper.token, token);
    assert_eq!(wrapper.name, "Controller");
    assert_eq!(wrapper.scope(), Scope::REQUEST);
    assert_eq!(wrapper.durable(), Some(true));
    assert!(wrapper.instance().is_none());
    assert!(
        !wrapper
            .getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
    assert!(module.controller_id(&token).is_some());
    assert!(Arc::ptr_eq(
        &wrapper,
        &module.getControllerById(wrapper.id()).unwrap()
    ));
}
#[test]
fn module_provider_is_uninitialized_until_injector_runs() {
    let module = Module::new::<App>("App");
    assert!(module.instance().unwrap().is_none());
    assert!(!module.isInstantiated());
    let wrapper = module.getProviderByKey(module.metatype()).unwrap();
    assert_eq!(wrapper.name, "App");
    assert!(Arc::ptr_eq(
        &wrapper,
        &module.getProviderById(wrapper.id()).unwrap()
    ));
}
#[test]
fn provider_and_injectable_lookup_are_separate() {
    let module = Module::new::<App>("App");
    let provider = ProviderRegistration::class::<Service>("Service", Scope::DEFAULT, None);
    let token = provider.token.clone();
    assert!(!module.hasProvider(&token));
    assert!(module.getProviderByKey(&token).is_none());
    assert!(!module.hasInjectable(&token));
    module.addProvider(provider.clone());
    assert!(module.hasProvider(&token));
    assert!(!module.hasInjectable(&token));
    let injectable = module.addInjectable(provider, None);
    assert!(module.hasInjectable(&token));
    assert!(!Arc::ptr_eq(
        &injectable,
        &module.getProviderByKey(&token).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &injectable,
        &module.getInjectableById(injectable.id()).unwrap()
    ));
}
#[test]
fn symbol_custom_export_and_imported_module_validation() {
    let module = Module::new::<App>("App");
    let imported = Module::new::<Imported>("Imported");
    module.addImport(imported.clone());
    let token = InjectionToken::Symbol(17);
    let registration =
        ProviderRegistration::custom(token.clone(), "Symbol", Provider::Value(Arc::new(1u32)));
    module.addProvider(registration.clone());
    module.addCustomExportedProvider(&registration).unwrap();
    module.addCustomExportedProvider(&registration).unwrap();
    assert_eq!(module.validateExportedProvider(&token).unwrap(), token);
    assert_eq!(
        module
            .validateExportedProvider(imported.metatype())
            .unwrap(),
        *imported.metatype()
    );
    assert!(
        module
            .validateExportedProvider(&InjectionToken::named("missing"))
            .is_err()
    );
    assert_eq!(module.exports(), vec![token]);
}
#[test]
fn custom_factory_metadata_and_alias_dependencies_are_retained() {
    use crate::injector::{constants::STATIC_CONTEXT, module::HostCollection};
    let module = Module::new::<App>("App");
    let key = InjectionToken::named("factory");
    let input = InjectionToken::named("input");
    let mut factory = ProviderRegistration::custom(
        key.clone(),
        "factory",
        Provider::Factory {
            inject: vec![input.clone()],
        },
    );
    factory.durable = Some(true);
    module.addCustomFactory(&factory, HostCollection::Providers);
    let wrapper = module.getProviderByKey(&key).unwrap();
    assert!(wrapper.isFactory());
    assert_eq!(wrapper.inject().unwrap(), vec![input.clone()]);
    assert_eq!(wrapper.durable(), Some(true));
    assert!(
        !wrapper
            .getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
    let alias = InjectionToken::named("alias");
    module.addCustomUseExisting(
        &ProviderRegistration::custom(alias.clone(), "alias", Provider::Existing(input.clone())),
        HostCollection::Providers,
    );
    let wrapper = module.getProviderByKey(&alias).unwrap();
    assert!(wrapper.isAlias());
    assert_eq!(wrapper.inject().unwrap(), vec![input]);
    assert!(wrapper.instance().is_none());
}
#[test]
fn value_provider_retains_arc_identity_and_resolved_state() {
    use crate::injector::{
        constants::STATIC_CONTEXT, instance_wrapper::Instance, module::HostCollection,
    };
    let module = Module::new::<App>("App");
    let key = InjectionToken::named("value");
    let value: Instance = Arc::new(1u32);
    module.addCustomValue(
        &ProviderRegistration::custom(key.clone(), "value", Provider::Value(value.clone())),
        HostCollection::Providers,
    );
    let wrapper = module.getProviderByKey(&key).unwrap();
    assert!(Arc::ptr_eq(&value, &wrapper.instance().unwrap()));
    assert!(
        wrapper
            .getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
}
#[test]
fn overriding_injectable_preserves_wrapper_identity_without_replacing_provider() {
    let module = Module::new::<App>("App");
    let key = InjectionToken::named("shared");
    let reg = ProviderRegistration::custom(key.clone(), "shared", Provider::Value(Arc::new(1u32)));
    module.addProvider(reg.clone());
    let injectable = module.addInjectable(reg, None);
    assert!(module.replace(&key, Provider::Value(Arc::new(2u32)), false));
    assert_eq!(
        *injectable.instance().unwrap().downcast::<u32>().unwrap(),
        2
    );
    assert_eq!(
        *module
            .getProviderByKey(&key)
            .unwrap()
            .instance()
            .unwrap()
            .downcast::<u32>()
            .unwrap(),
        1
    );
}

// CP21: native contract coverage for Module's registration and reference API.
use crate::{
    constants::EnhancerSubtype,
    injector::{
        constants::STATIC_CONTEXT,
        container::{ContextOptions, NestContainer},
        instance_wrapper::{Instance, Metatype, NativeConstructor},
        module::HostCollection,
        module_ref::{ModuleRef, ModuleRefGetOrResolveOpts},
    },
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
    unit_tests::support::executor::block_on,
};
#[derive(Default)]
struct ContractRoot;
#[derive(Default)]
struct ContractImported;
fn registered_module(options: ContextOptions) -> (Arc<NestContainer>, Arc<Module>) {
    let container = Arc::new(NestContainer::new(None, options));
    let definition =
        ModuleDefinition::static_module(ModuleMetadata::new::<ContractRoot>("ContractRoot"));
    let module = block_on(container.addModule(&definition))
        .unwrap()
        .moduleRef;
    module.addCoreProviders(&container);
    (container, module)
}
fn unresolved(wrapper: &crate::injector::instance_wrapper::InstanceWrapper) {
    assert!(wrapper.instance().is_none());
    assert!(
        !wrapper
            .getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
}
#[test]
fn class_provider_registration_and_entry_metadata() {
    let module = Module::new::<App>("App");
    let registration = ProviderRegistration::class::<Service>("Service", Scope::DEFAULT, None);
    let token = module.addProvider(registration);
    let wrapper = module.getProviderByKey(&token).unwrap();
    assert_eq!(wrapper.token, InjectionToken::of::<Service>());
    assert_eq!(wrapper.name, "Service");
    assert_eq!(wrapper.class_ref(), Some(std::any::TypeId::of::<Service>()));
    unresolved(&wrapper);
    let alias = InjectionToken::named("entry");
    let mut custom = ProviderRegistration::custom(
        alias.clone(),
        "Service",
        Provider::Class {
            metatype: Metatype::Class {
                type_id: std::any::TypeId::of::<Service>(),
                prototype: None,
            },
            scope: Scope::DEFAULT,
            durable: Some(true),
        },
    );
    // Compile-time registration represents upstream ENTRY_PROVIDER_WATERMARK.
    custom.entry = true;
    module.addProvider(custom);
    let wrapper = module.getProviderByKey(&alias).unwrap();
    assert_eq!(wrapper.name, "Service");
    assert_eq!(wrapper.durable(), Some(true));
    assert!(Arc::ptr_eq(&module.entryProviders()[0], &wrapper));
}

#[test]
fn injectable_metadata_and_host_association() {
    let module = Module::new::<App>("App");
    let reg = ProviderRegistration::class::<Service>("Service", Scope::DEFAULT, None);
    let wrapper = module.addInjectableWithSubtype(
        reg.clone(),
        Some(module.metatype()),
        Some(EnhancerSubtype::Interceptor),
    );
    assert_eq!(wrapper.token, reg.token);
    assert_eq!(wrapper.name, "Service");
    assert_eq!(wrapper.class_ref(), Some(std::any::TypeId::of::<Service>()));
    assert_eq!(
        wrapper.enhancer_subtype(),
        Some(EnhancerSubtype::Interceptor)
    );
    unresolved(&wrapper);
    let host = module.getProviderByKey(module.metatype()).unwrap();
    assert!(Arc::ptr_eq(&host.getEnhancersMetadata()[0], &wrapper));
    let second = module.addInjectable(reg, None);
    assert!(Arc::ptr_eq(&wrapper, &second));
    assert_eq!(
        second.enhancer_subtype(),
        Some(EnhancerSubtype::Interceptor)
    );
}

#[test]
fn custom_provider_variants_dispatch_and_classify() {
    let module = Module::new::<App>("App");
    let token = InjectionToken::named("custom");
    let class = ProviderRegistration::custom(
        token.clone(),
        "Service",
        Provider::Class {
            metatype: Metatype::Class {
                type_id: std::any::TypeId::of::<Service>(),
                prototype: None,
            },
            scope: Scope::REQUEST,
            durable: Some(true),
        },
    );
    let value =
        ProviderRegistration::custom(token.clone(), "value", Provider::Value(Arc::new(5u32)));
    let factory = ProviderRegistration::custom(
        token.clone(),
        "factory",
        Provider::Factory { inject: vec![] },
    );
    let existing = ProviderRegistration::custom(
        token.clone(),
        "alias",
        Provider::Existing(InjectionToken::of::<Service>()),
    );
    for (index, descriptor) in [&class, &value, &factory, &existing]
        .into_iter()
        .enumerate()
    {
        assert!(module.isCustomProvider(descriptor));
        assert_eq!(
            [
                module.isCustomClass(descriptor),
                module.isCustomValue(descriptor),
                module.isCustomFactory(descriptor),
                module.isCustomUseExisting(descriptor)
            ],
            std::array::from_fn(|i| i == index)
        );
        assert_eq!(
            module.addCustomProvider(descriptor, HostCollection::Providers),
            token
        );
        let wrapper = module.getProviderByKey(&token).unwrap();
        match index {
            0 => {
                assert_eq!(wrapper.class_ref(), Some(std::any::TypeId::of::<Service>()));
                assert_eq!(wrapper.scope(), Scope::REQUEST);
                assert_eq!(wrapper.durable(), Some(true));
                unresolved(&wrapper);
            }
            1 => {
                assert_eq!(wrapper.scope(), Scope::DEFAULT);
                assert!(wrapper.isNotMetatype());
                assert!(!wrapper.isFactory());
                assert_eq!(wrapper.class_ref(), Some(std::any::TypeId::of::<u32>()));
                assert_eq!(*wrapper.instance().unwrap().downcast::<u32>().unwrap(), 5);
                assert!(
                    wrapper
                        .getInstanceByContextId(&STATIC_CONTEXT, None)
                        .lock()
                        .unwrap()
                        .isResolved
                );
            }
            2 => {
                assert!(wrapper.isFactory());
                assert_eq!(wrapper.inject(), Some(vec![]));
                unresolved(&wrapper);
            }
            3 => {
                assert!(wrapper.isAlias());
                assert_eq!(
                    wrapper.inject(),
                    Some(vec![InjectionToken::of::<Service>()])
                );
                unresolved(&wrapper);
            }
            _ => unreachable!(),
        }
    }
    assert!(
        !module.isCustomProvider(&ProviderRegistration::class::<Service>(
            "Service",
            Scope::DEFAULT,
            None
        ))
    );
    let wrapper = module.addInjectableWithSubtype(value, None, Some(EnhancerSubtype::Guard));
    assert_eq!(wrapper.enhancer_subtype(), Some(EnhancerSubtype::Guard));
    assert_eq!(*wrapper.instance().unwrap().downcast::<u32>().unwrap(), 5);
    assert!(Arc::ptr_eq(
        &wrapper,
        &module
            .getWrapper(&token, HostCollection::Injectables)
            .unwrap()
    ));
}
#[test]
fn explicit_absent_payload_is_a_resolved_value_not_a_missing_provider() {
    let module = Module::new::<App>("App");
    let token = InjectionToken::named("optional_value");
    let absent: Instance = Arc::new(None::<u32>);
    let reg =
        ProviderRegistration::custom(token.clone(), "optional", Provider::Value(absent.clone()));
    assert!(module.isCustomValue(&reg));
    module.addProvider(reg);
    let wrapper = module.getProviderByKey(&token).unwrap();
    assert!(Arc::ptr_eq(&absent, &wrapper.instance().unwrap()));
    assert_eq!(
        *wrapper
            .instance()
            .unwrap()
            .downcast::<Option<u32>>()
            .unwrap(),
        None
    );
    assert!(
        wrapper
            .getInstanceByContextId(&STATIC_CONTEXT, None)
            .lock()
            .unwrap()
            .isResolved
    );
}
#[test]
fn value_decorator_success_error_panic_and_type_mismatch() {
    let (container, module) = registered_module(ContextOptions::default().withInstanceDecorator(
        Arc::new(|instance| match instance.downcast_ref::<u32>().copied() {
            Some(1) => Ok(Arc::new(11u32)),
            Some(2) => Err("decorator rejected value".into()),
            Some(3) => panic!("decorator unwind"),
            Some(4) => Ok(Arc::new("wrong type")),
            _ => Ok(instance),
        }),
    ));
    for input in 1u32..=4 {
        let original: Instance = Arc::new(input);
        let token = InjectionToken::named(format!("value-{input}"));
        container
            .addProvider(
                NativeProvider::value(token.clone(), "value", original.clone()),
                &module.token(),
            )
            .unwrap();
        let result = module.getProviderByKey(&token).unwrap().instance().unwrap();
        assert_eq!(
            *result.clone().downcast::<u32>().unwrap(),
            if input == 1 { 11 } else { input }
        );
        if input != 1 {
            assert!(Arc::ptr_eq(&result, &original));
        }
    }
    let core_config = module
        .getProviderByKey(&InjectionToken::of::<
            crate::application_config::ApplicationConfig,
        >())
        .unwrap()
        .instance()
        .unwrap();
    assert!(Arc::ptr_eq(
        &core_config
            .downcast::<crate::application_config::ApplicationConfig>()
            .unwrap(),
        &container.applicationConfig()
    ));
}
#[test]
fn custom_export_union_supports_dynamic_module_and_symbols() {
    let module = Module::new::<App>("App");
    let imported = Module::new::<ContractImported>("ContractImported");
    let dynamic = ModuleDefinition::dynamic_module(ModuleMetadata::new::<ContractImported>(
        "ContractImported",
    ));
    let static_def = ModuleDefinition::static_module(ModuleMetadata::new::<ContractImported>(
        "ContractImported",
    ));
    assert!(module.isDynamicModule(&dynamic));
    assert!(!module.isDynamicModule(&static_def));
    assert!(module.addExportedProviderOrModule(&dynamic).is_err());
    module.addImport(imported.clone());
    module.addExportedProviderOrModule(&dynamic).unwrap();
    module.addExportedProviderOrModule(&static_def).unwrap();
    let provider = ProviderRegistration::custom(
        InjectionToken::Symbol(99),
        "sym",
        Provider::Value(Arc::new(4u32)),
    );
    module.addProvider(provider.clone());
    module.addExportedProviderOrModule(&provider).unwrap();
    assert_eq!(
        module.exports(),
        vec![imported.metatype().clone(), provider.token]
    );
}
#[test]
fn module_reference_preserves_options_and_scoped_lookup() {
    let (container, module) = registered_module(ContextOptions::default());
    let token = InjectionToken::named("visible");
    let value: Instance = Arc::new(7u32);
    module.addProvider(ProviderRegistration::custom(
        token.clone(),
        "visible",
        Provider::Value(value.clone()),
    ));
    let reference = module.createModuleReferenceType(&container);
    let options = ModuleRefGetOrResolveOpts {
        strict: false,
        each: false,
    };
    assert!(Arc::ptr_eq(
        &reference.get(&token, options).unwrap().one().unwrap(),
        &value
    ));
    assert!(!options.strict && !options.each);
    assert!(
        reference
            .get(&InjectionToken::named("fail"), Default::default())
            .is_err()
    );
    let options = ModuleRefGetOrResolveOpts {
        strict: true,
        each: true,
    };
    let resolved = block_on(reference.resolve(&token, Some(crate::ContextId::new()), options))
        .unwrap()
        .each();
    assert_eq!(resolved.len(), 1);
    assert!(Arc::ptr_eq(&resolved[0], &value));
    assert!(options.strict && options.each);
    let embedded = module
        .getProviderByKey(&InjectionToken::of::<ModuleRef>())
        .unwrap()
        .instance()
        .unwrap()
        .downcast::<ModuleRef>()
        .unwrap();
    assert!(Arc::ptr_eq(
        &embedded
            .get(&token, Default::default())
            .unwrap()
            .one()
            .unwrap(),
        &value
    ));
}
#[test]
fn module_reference_creates_fresh_classes_and_rejects_non_classes() {
    let (container, module) = registered_module(ContextOptions::default());
    let reference = module.createModuleReferenceType(&container);
    let class = NativeProvider::new(ProviderRegistration::class::<Service>(
        "Service",
        Scope::DEFAULT,
        None,
    ))
    .with_constructor(NativeConstructor::sync(vec![], |_| Ok(Arc::new(Service))));
    let a = block_on(reference.create(class.clone(), None)).unwrap();
    let b = block_on(reference.create(class, None)).unwrap();
    assert!(a.is::<Service>() && b.is::<Service>());
    assert!(!Arc::ptr_eq(&a, &b));
    assert!(!module.hasProvider(&InjectionToken::of::<Service>()));
    let value = NativeProvider::value(InjectionToken::named("value"), "value", Arc::new(1u32));
    assert_eq!(
        block_on(reference.create(value, None)).err().unwrap(),
        crate::errors::exceptions::InvalidClassException::new("value").to_string()
    );
}
#[test]
fn collection_snapshots_and_module_identity() {
    let module = Module::new::<App>("App");
    let id = module.id().to_owned();
    let imported = Module::new::<Imported>("Imported");
    module.addImport(imported.clone());
    assert!(Arc::ptr_eq(&module.imports()[0], &imported));
    let key = module.addProvider(ProviderRegistration::class::<Service>(
        "Service",
        Scope::DEFAULT,
        None,
    ));
    let providers = module.providers();
    assert_eq!(providers.last().unwrap().0, key);
    assert!(Arc::ptr_eq(
        &providers.last().unwrap().1,
        &module.getProviderByKey(&key).unwrap()
    ));
    let enhancer = module.addInjectable(
        ProviderRegistration::class::<Service>("Service", Scope::DEFAULT, None),
        None,
    );
    assert!(Arc::ptr_eq(&module.injectables()[0].1, &enhancer));
    let reg = ProviderRegistration::class::<Controller>("Controller", Scope::DEFAULT, None);
    module.addController(reg.clone());
    assert_eq!(module.controllers()[0].0, reg.token);
    module.addExportedProviderOrModule(&key).unwrap();
    assert_eq!(module.exports(), vec![key]);
    module.set_token("new token");
    module.set_distance(3);
    module.set_isGlobal(true);
    module.set_initOnPreview(true);
    assert_eq!(module.id(), id);
    assert_eq!(module.token(), "new token");
    assert_eq!(module.name(), "App");
    assert_eq!(module.distance(), 3);
    assert!(module.isGlobal() && module.initOnPreview());
}
#[test]
fn concurrent_scoped_registration_retains_one_wrapper() {
    let module = Module::new::<App>("App");
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let wrappers = std::thread::scope(|scope| {
        let handles = (0..8)
            .map(|_| {
                let module = module.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    let provider =
                        ProviderRegistration::class::<Service>("Service", Scope::REQUEST, None);
                    let token = module.addProvider(provider);
                    module.getProviderByKey(&token).unwrap()
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(wrappers.iter().all(|w| Arc::ptr_eq(w, &wrappers[0])));
    assert_eq!(module.providers().len(), 2);
}
#[test]
fn value_decorator_can_reenter_module_without_registry_lock() {
    use std::sync::{Mutex, Weak, mpsc};
    let current: Arc<Mutex<Weak<Module>>> = Arc::new(Mutex::new(Weak::new()));
    let handle = current.clone();
    let (container, module) = registered_module(ContextOptions::default().withInstanceDecorator(
        Arc::new(move |instance| {
            if instance.is::<u32>() {
                let module = handle.lock().unwrap().upgrade().expect("module");
                assert!(module.hasProvider(module.metatype()));
                let _ = module.providers();
            }
            Ok(instance)
        }),
    ));
    *current.lock().unwrap() = Arc::downgrade(&module);
    let (tx, rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let result = container.addProvider(
            NativeProvider::value(
                InjectionToken::named("reentrant"),
                "reentrant",
                Arc::new(3u32),
            ),
            &module.token(),
        );
        tx.send(result.is_ok()).unwrap();
    });
    assert!(rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap());
    worker.join().unwrap();
}

#[test]
fn enhancer_metatype_lookup_uses_only_declaring_module_injectables() {
    use crate::{
        exceptions::base_exception_filter_context::BaseExceptionFilterContext,
        guards::guards_context_creator::GuardsContextCreator,
        interceptors::interceptors_context_creator::InterceptorsContextCreator,
        pipes::pipes_context_creator::PipesContextCreator,
    };
    let module = Module::new::<App>("App");
    let other = Module::new::<Imported>("Imported");
    let registration = || ProviderRegistration::class::<Service>("Service", Scope::DEFAULT, None);
    let token = module.addProvider(registration());
    assert!(GuardsContextCreator.getInstanceByMetatype(Some(&module), &token).is_none());
    let expected = module.addInjectable(registration(), None);
    for host in [None, Some(other.as_ref()), Some(module.as_ref())] {
        for wrapper in [
            GuardsContextCreator.getInstanceByMetatype(host, &token),
            PipesContextCreator.getInstanceByMetatype(host, &token),
            InterceptorsContextCreator.getInstanceByMetatype(host, &token),
            BaseExceptionFilterContext.getInstanceByMetatype(host, &token),
        ] {
            if host.is_some_and(|m| std::ptr::eq(m, module.as_ref())) {
                assert!(Arc::ptr_eq(&wrapper.unwrap(), &expected));
            } else {
                assert!(wrapper.is_none());
            }
        }
    }
}

#[test]
fn module_exposes_real_reference_and_shared_config_as_values() {
    use crate::{
        application_config::ApplicationConfig,
        injector::{container::NestContainer, module_ref::ModuleRef},
    };
    let container = Arc::new(NestContainer::default());
    let module = Module::new::<App>("App");
    module.addModuleRef(&container);
    module.addApplicationConfig(container.applicationConfig());
    let reference = module
        .getProviderByKey(&InjectionToken::of::<ModuleRef>())
        .unwrap();
    assert!(reference.instance().unwrap().is::<ModuleRef>());
    let config = module
        .getProviderByKey(&InjectionToken::of::<ApplicationConfig>())
        .unwrap();
    let value = config
        .instance()
        .unwrap()
        .downcast::<ApplicationConfig>()
        .unwrap();
    assert!(Arc::ptr_eq(&container.applicationConfig(), &value));
}
