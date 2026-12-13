use crate::{
    application_config::ApplicationConfig,
    injector::{
        container::{ContextOptions, NestContainer},
        instance_wrapper::{InjectionToken, Instance},
        module::Module,
    },
    interfaces::module_definition_interface::{
        ForwardReference, ModuleDefinition, ModuleMetadata, NativeProvider,
    },
    unit_tests::support::executor::block_on,
};
use std::sync::Arc;
#[derive(Default)]
struct First;
#[derive(Default)]
struct Second;
#[derive(Default)]
struct Third;
fn first() -> ModuleDefinition {
    ModuleDefinition::static_module(ModuleMetadata::new::<First>("First"))
}
fn second() -> ModuleDefinition {
    ModuleDefinition::static_module(ModuleMetadata::new::<Second>("Second"))
}
fn third() -> ModuleDefinition {
    ModuleDefinition::static_module(ModuleMetadata::new::<Third>("Third"))
}
fn value() -> NativeProvider {
    NativeProvider::value(InjectionToken::named("Value"), "Value", Arc::new(1u32))
}
#[test]
fn missing_module_rejects_provider_controller_export_and_injectable() {
    let c = NestContainer::default();
    let expected =
        crate::errors::exceptions::unknown_module_exception::UnknownModuleException::new(Some(
            "missing",
        ))
        .to_string();
    assert_eq!(c.addProvider(value(), "missing").unwrap_err(), expected);
    assert_eq!(c.addController(value(), "missing").unwrap_err(), expected);
    assert_eq!(
        c.addExportedProviderOrModule(&InjectionToken::named("Value"), "missing")
            .unwrap_err(),
        expected
    );
    assert_eq!(
        c.addInjectable(value(), "missing", None).err().unwrap(),
        expected
    );
}
#[test]
fn duplicate_module_registration_returns_same_instance() {
    let c = NestContainer::default();
    let a = block_on(c.addModule(&first())).unwrap();
    let b = block_on(c.addModule(&first())).unwrap();
    assert!(a.inserted && !b.inserted);
    assert!(Arc::ptr_eq(&a.moduleRef, &b.moduleRef));
    assert_eq!(c.getModules().len(), 1);
}
#[test]
fn concurrent_module_registration_has_one_insertion() {
    let c = Arc::new(NestContainer::default());
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let c = c.clone();
            let b = barrier.clone();
            std::thread::spawn(move || {
                b.wait();
                block_on(c.addModule(&first())).unwrap()
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.inserted).count(), 1);
    assert!(
        results
            .iter()
            .all(|r| Arc::ptr_eq(&r.moduleRef, &results[0].moduleRef))
    );
    assert_eq!(c.getModules().len(), 1);
}
#[test]
fn remove_ignores_foreign_instance_with_same_token() {
    let c = NestContainer::default();
    let a = block_on(c.addModule(&first())).unwrap().moduleRef;
    let foreign = Module::new::<Second>("Foreign");
    foreign.set_token(a.token());
    c.removeModules(&[foreign]);
    assert!(Arc::ptr_eq(&a, &c.getModuleByKey(&a.token()).unwrap()));
}
#[test]
fn remove_cleans_imports_dynamic_metadata_global_and_wrappers() {
    let c = NestContainer::default();
    let mut global = ModuleMetadata::new::<First>("Global");
    global.global = true;
    let global = block_on(c.addModule(&ModuleDefinition::dynamic_module(global)))
        .unwrap()
        .moduleRef;
    let other = block_on(c.addModule(&second())).unwrap().moduleRef;
    let wrapper = global.getProviderByKey(global.metatype()).unwrap();
    c.bindGlobalScope();
    assert!(other.imports().iter().any(|m| Arc::ptr_eq(m, &global)));
    assert!(c.getDynamicMetadataByToken(&global.token()).is_some());
    c.removeModules(std::slice::from_ref(&global));
    assert!(c.getModuleByKey(&global.token()).is_none());
    assert!(c.getDynamicMetadataByToken(&global.token()).is_none());
    assert!(c.metadata(&global.token()).is_none());
    assert!(wrapper.isDetached());
    c.bindGlobalScope();
    assert!(other.imports().is_empty());
}
#[test]
fn replace_keeps_registry_position_and_relinks_existing_imports() {
    let c = NestContainer::default();
    let a = block_on(c.addModule(&first())).unwrap().moduleRef;
    let b = block_on(c.addModule(&second())).unwrap().moduleRef;
    b.addImport(a.clone());
    let old = a.getProviderByKey(a.metatype()).unwrap();
    let replaced = block_on(c.replaceModule(&first(), &third())).unwrap();
    assert!(replaced.inserted);
    assert_eq!(replaced.moduleRef.token(), a.token());
    assert_eq!(
        replaced.moduleRef.metatype(),
        &InjectionToken::of::<Third>()
    );
    assert_eq!(
        c.getModules()
            .values()
            .iter()
            .map(|m| m.name())
            .collect::<Vec<_>>(),
        ["Third", "Second"]
    );
    assert!(Arc::ptr_eq(&replaced.moduleRef, &b.imports()[0]));
    assert!(old.isDetached());
    c.removeModules(&[a]);
    assert!(Arc::ptr_eq(
        &replaced.moduleRef,
        &c.getModuleByKey(&replaced.moduleRef.token()).unwrap()
    ));
}
#[test]
fn replace_global_dynamic_with_static_removes_old_metadata() {
    let c = NestContainer::default();
    let mut md = ModuleMetadata::new::<First>("Global");
    md.global = true;
    let original = ModuleDefinition::dynamic_module(md);
    let global = block_on(c.addModule(&original)).unwrap().moduleRef;
    assert!(global.isGlobal());
    assert_eq!(global.distance(), usize::MAX);
    let new = block_on(c.replaceModule(&original, &second()))
        .unwrap()
        .moduleRef;
    assert!(!new.isGlobal());
    assert!(c.getDynamicMetadataByToken(&global.token()).is_none());
    let third = block_on(c.addModule(&third())).unwrap().moduleRef;
    c.bindGlobalScope();
    assert!(third.imports().is_empty());
}
#[test]
fn global_binding_skips_self_and_internal_core() {
    let c = NestContainer::default();
    let core = block_on(c.addModule(&first())).unwrap().moduleRef;
    c.registerCoreModuleRef(core.clone());
    let mut metadata = ModuleMetadata::new::<Second>("Global");
    metadata.global = true;
    assert!(c.isGlobalModule(&metadata));
    assert!(!c.isGlobalModule(&ModuleMetadata::new::<First>("First")));
    let global = block_on(c.addModule(&ModuleDefinition::static_module(metadata)))
        .unwrap()
        .moduleRef;
    let normal = block_on(c.addModule(&third())).unwrap().moduleRef;
    c.bindGlobalScope();
    c.bindGlobalScope();
    assert!(core.imports().is_empty());
    assert!(global.imports().is_empty());
    assert_eq!(normal.imports().len(), 1);
    assert!(Arc::ptr_eq(&normal.imports()[0], &global));
    assert!(Arc::ptr_eq(&c.getInternalCoreModuleRef().unwrap(), &core));
}
#[test]
fn dynamic_import_batch_attempts_later_entries_after_error() {
    let c = NestContainer::default();
    let bad = ModuleDefinition::Forward(ForwardReference::new(|| Err("bad import".into())));
    let later_bad = ModuleDefinition::Forward(ForwardReference::new(|| Err("later bad".into())));
    let result = block_on(c.addDynamicModules(&[bad, first(), later_bad, second()]));
    assert_eq!(result.err().as_deref(), Some("bad import"));
    assert_eq!(
        c.getModules()
            .values()
            .iter()
            .map(|m| m.name())
            .collect::<Vec<_>>(),
        ["First", "Second"]
    );
    assert!(block_on(c.addDynamicModules(&[])).unwrap().is_empty());
}
#[test]
fn clear_removes_modules_and_core_reference() {
    let c = NestContainer::default();
    let module = block_on(c.addModule(&first())).unwrap().moduleRef;
    c.registerCoreModuleRef(module.clone());
    assert!(Arc::ptr_eq(&module, &c.getModules().internalCoreModule().unwrap()));
    c.clear();
    assert!(c.getModules().internalCoreModule().is_none());
    assert!(c.getModules().is_empty());
    assert!(c.metadata(&module.token()).is_none());
    assert!(c.getInternalCoreModuleRef().is_none());
}
#[test]
fn configuration_adapter_and_module_lookup_preserve_identity() {
    let config = Arc::new(ApplicationConfig::default());
    let c = NestContainer::new(Some(config.clone()), ContextOptions::default());
    assert!(Arc::ptr_eq(&c.applicationConfig(), &config));
    let adapter: Instance = Arc::new(crate::unit_tests::support::noop_adapter::NoopHttpAdapter);
    c.setHttpAdapter(adapter.clone());
    assert!(Arc::ptr_eq(&c.getHttpAdapterRef().unwrap(), &adapter));
    let module = block_on(c.addModule(&first())).unwrap().moduleRef;
    assert!(Arc::ptr_eq(
        &c.getModuleByKey(&module.token()).unwrap(),
        &module
    ));
}
#[test]
fn dynamic_metadata_registered_only_for_dynamic_definition() {
    let c = NestContainer::default();
    let a = block_on(c.addModule(&first())).unwrap().moduleRef;
    assert!(c.getDynamicMetadataByToken(&a.token()).is_none());
    let b = block_on(
        c.addModule(&ModuleDefinition::dynamic_module(ModuleMetadata::new::<
            Second,
        >("Second"))),
    )
    .unwrap()
    .moduleRef;
    assert!(Arc::ptr_eq(
        &c.metadata(&b.token()).unwrap(),
        &c.getDynamicMetadataByToken(&b.token()).unwrap()
    ));
}

#[test]
fn nil_registrations_preserve_upstream_error_precedence() {
    use crate::errors::exceptions::{
        circular_dependency_exception::CircularDependencyException,
        unknown_module_exception::UnknownModuleException,
    };
    let c = NestContainer::default();
    let module = block_on(c.addModule(&first())).unwrap().moduleRef;
    let circular = CircularDependencyException::new(Some("First")).to_string();
    let unknown = UnknownModuleException::new(Some("missing")).to_string();
    assert_eq!(
        c.addProvider(None, "missing").unwrap_err(),
        CircularDependencyException::new(None).to_string()
    );
    assert_eq!(c.addProvider(None, &module.token()).unwrap_err(), circular);
    assert_eq!(
        c.addController(None, &module.token()).unwrap_err(),
        circular
    );
    assert_eq!(
        c.addExportedProviderOrModule(None, &module.token())
            .unwrap_err(),
        circular
    );
    assert_eq!(c.addController(None, "missing").unwrap_err(), unknown);
    assert_eq!(
        c.addExportedProviderOrModule(None, "missing").unwrap_err(),
        unknown
    );
    assert_eq!(
        c.addInjectable(None, "missing", None).err().unwrap(),
        unknown
    );
    assert!(module.controllers().is_empty());
    assert!(module.exports().is_empty());
}

#[test]
fn absent_module_and_empty_forward_reference_report_scope_and_allow_retry() {
    use crate::errors::exceptions::undefined_forwardref_exception::UndefinedForwardRefException;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let c = NestContainer::default();
    let expected = UndefinedForwardRefException::new(&[]).to_string();
    assert_eq!(block_on(c.addModule(None)).err().unwrap(), expected);
    assert_eq!(
        block_on(c.replaceModule(None, &second())).err().unwrap(),
        expected
    );
    assert_eq!(
        block_on(c.replaceModule(&first(), None)).err().unwrap(),
        expected
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    let reference = ModuleDefinition::Forward(ForwardReference::optional({
        let attempts = attempts.clone();
        move || Ok((attempts.fetch_add(1, Ordering::SeqCst) > 0).then(first))
    }));
    let mut inserted = Vec::new();
    assert_eq!(
        block_on(c.add_module_tracked(Some(&reference), &["Parent".into()], &mut inserted))
            .err()
            .unwrap(),
        UndefinedForwardRefException::new(&["Parent"]).to_string()
    );
    assert!(inserted.is_empty());
    assert!(c.getModules().is_empty());
    let result = block_on(c.addModule(&reference)).unwrap();
    assert!(result.inserted);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[test]
fn deep_hash_distinguishes_module_types_with_large_or_opaque_values() {
    struct Opaque {
        _callback: Box<dyn Fn() + Send + Sync>,
    }
    for opaque in [false, true] {
        let c = NestContainer::new(
            None,
            ContextOptions {
                deepHash: true,
                ..Default::default()
            },
        );
        let mut a = ModuleMetadata::new::<First>("SameName");
        let mut b = ModuleMetadata::new::<Second>("SameName");
        let value: Instance = if opaque {
            Arc::new(Opaque {
                _callback: Box::new(|| {}),
            })
        } else {
            Arc::new(u128::MAX)
        };
        for md in [&mut a, &mut b] {
            md.providers.push(NativeProvider::value(
                InjectionToken::named("OPTIONS"),
                "OPTIONS",
                value.clone(),
            ));
        }
        let a = ModuleDefinition::dynamic_module(a);
        let b = ModuleDefinition::dynamic_module(b);
        let x = block_on(c.addModule(&a)).unwrap();
        let y = block_on(c.addModule(&b)).unwrap();
        assert_ne!(x.moduleRef.token(), y.moduleRef.token());
        assert_eq!(
            c.getModules()
                .values()
                .iter()
                .map(|m| m.metatype().clone())
                .collect::<Vec<_>>(),
            [
                InjectionToken::of::<First>(),
                InjectionToken::of::<Second>()
            ]
        );
        assert!(!block_on(c.addModule(&a)).unwrap().inserted);
    }
}

#[test]
fn discovery_tracks_registered_replaced_and_removed_wrappers() {
    use crate::discovery::discoverable_meta_host_collection::DiscoverableMetaHostCollection as D;
    use crate::injector::{
        instance_wrapper::{Provider, Scope},
        module::ProviderRegistration,
    };
    struct Service;
    struct Replacement;
    struct Controller;
    D::addClassMetaHostLink(std::any::TypeId::of::<Service>(), "cp20-provider");
    D::addClassMetaHostLink(std::any::TypeId::of::<Replacement>(), "cp20-replacement");
    D::addClassMetaHostLink(std::any::TypeId::of::<Controller>(), "cp20-controller");
    let c = NestContainer::default();
    let mut metadata = ModuleMetadata::new::<First>("Global");
    metadata.global = true;
    let m = block_on(c.addModule(&ModuleDefinition::dynamic_module(metadata)))
        .unwrap()
        .moduleRef;
    let provider = || {
        NativeProvider::new(ProviderRegistration::class::<Service>(
            "Service",
            Scope::DEFAULT,
            None,
        ))
    };
    let controller = || {
        NativeProvider::new(ProviderRegistration::class::<Controller>(
            "Controller",
            Scope::DEFAULT,
            None,
        ))
    };
    c.addProvider(provider(), &m.token()).unwrap();
    c.addController(controller(), &m.token()).unwrap();
    let old = D::getProvidersByMetaKey(&c.getModules(), "cp20-provider")[0].clone();
    let old_controller = D::getControllersByMetaKey(&c.getModules(), "cp20-controller")[0].clone();
    c.addProvider(provider(), &m.token()).unwrap();
    c.addController(controller(), &m.token()).unwrap();
    let found = D::getProvidersByMetaKey(&c.getModules(), "cp20-provider");
    assert_eq!(found.len(), 1);
    assert!(!Arc::ptr_eq(&found[0], &old));
    assert!(old.isDetached());
    let found = D::getControllersByMetaKey(&c.getModules(), "cp20-controller");
    assert_eq!(found.len(), 1);
    assert!(!Arc::ptr_eq(&found[0], &old_controller));
    assert!(old_controller.isDetached());
    c.replace(
        &InjectionToken::of::<Service>(),
        Provider::Value(Arc::new(Replacement)),
        true,
    );
    assert!(D::getProvidersByMetaKey(&c.getModules(), "cp20-provider").is_empty());
    assert_eq!(
        D::getProvidersByMetaKey(&c.getModules(), "cp20-replacement").len(),
        1
    );
    c.removeModules(std::slice::from_ref(&m));
    assert!(D::getProvidersByMetaKey(&c.getModules(), "cp20-replacement").is_empty());
    assert!(D::getControllersByMetaKey(&c.getModules(), "cp20-controller").is_empty());
    assert!(c.getDynamicMetadataByToken(&m.token()).is_none());
    let normal = block_on(c.addModule(&second())).unwrap().moduleRef;
    c.bindGlobalScope();
    assert!(normal.imports().is_empty());
}

#[test]
fn binds_all_globals_and_replacement_global_flag() {
    let c = NestContainer::default();
    let old = block_on(c.addModule(&first())).unwrap().moduleRef;
    let mut a = ModuleMetadata::new::<Second>("GlobalA");
    a.global = true;
    let mut b = ModuleMetadata::new::<Third>("GlobalB");
    b.global = true;
    let a = block_on(c.replaceModule(&first(), &ModuleDefinition::static_module(a)))
        .unwrap()
        .moduleRef;
    let b = block_on(c.addModule(&ModuleDefinition::dynamic_module(b)))
        .unwrap()
        .moduleRef;
    assert_eq!(a.token(), old.token());
    assert!(a.isGlobal());
    assert_eq!(a.distance(), usize::MAX);
    #[derive(Default)]
    struct Consumer;
    let target = block_on(
        c.addModule(&ModuleDefinition::static_module(ModuleMetadata::new::<
            Consumer,
        >("Consumer"))),
    )
    .unwrap()
    .moduleRef;
    c.addGlobalModule(a.clone());
    c.bindGlobalsToImports(&target);
    c.bindGlobalsToImports(&target);
    assert_eq!(
        target
            .imports()
            .iter()
            .map(|m| m.token())
            .collect::<Vec<_>>(),
        [a.token(), b.token()]
    );
}

#[test]
fn dynamic_imports_are_registered_tracked_and_deduplicated() {
    let c = NestContainer::default();
    let mut child = ModuleMetadata::new::<Second>("Child");
    child.imports.push(third());
    let child = ModuleDefinition::dynamic_module(child);
    let mut root = ModuleMetadata::new::<First>("Root");
    root.imports = vec![child.clone(), child, third()];
    let root = ModuleDefinition::dynamic_module(root);
    let mut inserted = Vec::new();
    let result = block_on(c.add_module_tracked(Some(&root), &[], &mut inserted)).unwrap();
    assert!(result.inserted);
    assert_eq!(
        inserted.iter().map(|m| m.name()).collect::<Vec<_>>(),
        ["Root", "Child", "Third"]
    );
    assert_eq!(c.getModules().len(), 3);
    assert!(c.getDynamicMetadataByToken(&inserted[1].token()).is_some());
    c.removeModules(&inserted);
    assert!(c.getModules().is_empty());
}

#[test]
fn dynamic_import_failure_retains_all_insertions_for_rollback() {
    let c = NestContainer::default();
    let mut root = ModuleMetadata::new::<First>("Root");
    root.imports = vec![
        ModuleDefinition::Forward(ForwardReference::optional(|| Ok(None))),
        second(),
        third(),
    ];
    let root = ModuleDefinition::dynamic_module(root);
    let mut inserted = Vec::new();
    let error = block_on(c.add_module_tracked(Some(&root), &["Outer".into()], &mut inserted))
        .err()
        .unwrap();
    assert!(error.contains("Outer") && error.contains("Root"), "{error}");
    assert_eq!(inserted.len(), 3);
    assert_eq!(c.getModules().len(), 3);
    c.removeModules(&inserted);
    assert!(c.getModules().is_empty());
}

#[test]
fn keyed_dynamic_metadata_returns_real_entries_and_empty_defaults() {
    use crate::injector::container::{DynamicMetadataEntries as E, DynamicMetadataKey as K};
    let c = NestContainer::default();
    let mut md = ModuleMetadata::new::<First>("Dynamic");
    md.imports.push(second());
    md.providers.push(value());
    md.controllers.push(value());
    md.exports.push(InjectionToken::named("Value"));
    let md = Arc::new(md);
    block_on(c.addDynamicMetadata("token", None)).unwrap();
    assert!(c.getDynamicMetadataByToken("token").is_none());
    block_on(c.addDynamicMetadata("token", md.clone())).unwrap();
    assert!(Arc::ptr_eq(
        &md,
        &c.getDynamicMetadataByToken("token").unwrap()
    ));
    assert_eq!(c.getModules().len(), 1);
    assert!(
        matches!(c.get_dynamic_metadata_by_key("token",K::Imports),E::Imports(v) if v.len()==1)
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("token",K::Providers),E::Providers(v) if v[0].registration.token==InjectionToken::named("Value"))
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("token",K::Controllers),E::Controllers(v) if v.len()==1)
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("token",K::Exports),E::Exports(v) if v==[InjectionToken::named("Value")])
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("missing",K::Imports),E::Imports(v) if v.is_empty())
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("missing",K::Providers),E::Providers(v) if v.is_empty())
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("missing",K::Controllers),E::Controllers(v) if v.is_empty())
    );
    assert!(
        matches!(c.get_dynamic_metadata_by_key("missing",K::Exports),E::Exports(v) if v.is_empty())
    );
}

#[test]
fn adapter_host_graph_and_compiler_are_application_local() {
    let a = NestContainer::default();
    let b = NestContainer::default();
    assert!(!Arc::ptr_eq(&a.serializedGraph(), &b.serializedGraph()));
    assert!(Arc::ptr_eq(&a.serializedGraph(), &a.serializedGraph()));
    assert!(Arc::ptr_eq(&a.getModuleCompiler(), &a.getModuleCompiler()));
    assert!(Arc::ptr_eq(
        &a.getModuleTokenFactory(),
        &a.getModuleCompiler().moduleOpaqueKeyFactory()
    ));
    assert!(!Arc::ptr_eq(
        &a.getHttpAdapterHostRef(),
        &b.getHttpAdapterHostRef()
    ));
    assert!(a.getHttpAdapterRef().is_none());
    let value: Instance = Arc::new(123usize);
    a.setHttpAdapter(value.clone());
    assert!(Arc::ptr_eq(
        &value,
        &a.getHttpAdapterHostRef().httpAdapter().unwrap()
    ));
    assert!(b.getHttpAdapterRef().is_none());
}

#[test]
fn import_registration_and_export_validation() {
    let c = NestContainer::default();
    let a = block_on(c.addModule(&first())).unwrap().moduleRef;
    assert!(block_on(c.addImport(&second(), "absent")).is_ok());
    assert!(block_on(c.addImport(&second(), &a.token())).is_err());
    let b = block_on(c.addModule(&second())).unwrap().moduleRef;
    block_on(c.addImport(&second(), &a.token())).unwrap();
    assert!(Arc::ptr_eq(&b, &a.imports()[0]));
    assert!(
        c.addExportedProviderOrModule(&InjectionToken::named("Value"), &a.token())
            .is_err()
    );
    let key = c.addProvider(value(), &a.token()).unwrap();
    c.addExportedProviderOrModule(&key, &a.token()).unwrap();
    assert!(a.exports().contains(&key));
    let controller = NativeProvider::new(crate::injector::module::ProviderRegistration::class::<
        Third,
    >(
        "Controller",
        crate::injector::instance_wrapper::Scope::DEFAULT,
        None,
    ));
    let key = controller.registration.token.clone();
    c.addController(controller, &a.token()).unwrap();
    let injectable = c.addInjectable(value(), &a.token(), Some(&key)).unwrap();
    assert!(Arc::ptr_eq(&injectable, &a.injectables()[0].1));
}

#[test]
fn register_request_provider_is_context_local() {
    use crate::injector::instance_wrapper::ContextId;
    let c = NestContainer::default();
    let a = block_on(c.addModule(&first())).unwrap().moduleRef;
    let x = ContextId::new();
    let y = ContextId::new();
    assert!(c.registerRequestProvider(Arc::new(1u32), &x).is_err());
    c.addProvider(
        crate::router::request::request_providers::requestProvider(),
        &a.token(),
    )
    .unwrap();
    c.registerCoreModuleRef(a.clone());
    let v1: Instance = Arc::new(1u32);
    let v2: Instance = Arc::new(2u32);
    c.registerRequestProvider(v1.clone(), &x).unwrap();
    c.registerRequestProvider(v2.clone(), &y).unwrap();
    let wrapper = a
        .getProviderByKey(&InjectionToken::named(crate::router::REQUEST))
        .unwrap();
    for (ctx, value) in [(&x, &v1), (&y, &v2)] {
        let host = wrapper.getInstanceByContextId(ctx, None);
        let slot = host.lock().unwrap();
        assert!(slot.isResolved);
        assert!(Arc::ptr_eq(slot.instance.as_ref().unwrap(), value));
    }
}

#[test]
fn preview_allowlist_and_async_module_input() {
    #[derive(Default)]
    struct Allowed;
    crate::inspector::initialize_on_preview_allowlist::InitializeOnPreviewAllowlist::add(
        std::any::TypeId::of::<Allowed>(),
    );
    let c = NestContainer::new(
        None,
        ContextOptions {
            preview: true,
            snapshot: true,
            ..Default::default()
        },
    );
    assert!(c.contextOptions().preview && c.contextOptions().snapshot);
    let allowed = block_on(c.add_module_async(async {
        Ok(ModuleDefinition::static_module(ModuleMetadata::new::<
            Allowed,
        >("Allowed")))
    }))
    .unwrap()
    .moduleRef;
    let ordinary = block_on(c.addModule(&first())).unwrap().moduleRef;
    assert!(allowed.initOnPreview());
    assert!(!ordinary.initOnPreview());
    assert_eq!(
        block_on(c.add_module_async(async { Err("async failed".into()) }))
            .err()
            .unwrap(),
        "async failed"
    );
}

#[test]
fn registry_cleanup_releases_application_destructors_outside_mutation_lock() {
    use std::sync::{
        Weak,
        atomic::{AtomicUsize, Ordering},
    };
    struct Reenter {
        container: Weak<NestContainer>,
        calls: Arc<AtomicUsize>,
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            if let Some(c) = self.container.upgrade() {
                block_on(c.addModule(&third())).unwrap();
                self.calls.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    for replace in [false, true] {
        let c = Arc::new(NestContainer::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut md = ModuleMetadata::new::<First>("Retired");
        md.providers.push(NativeProvider::value(
            InjectionToken::named("drop"),
            "drop",
            Arc::new(Reenter {
                container: Arc::downgrade(&c),
                calls: calls.clone(),
            }),
        ));
        let def = ModuleDefinition::static_module(md);
        let m = block_on(c.addModule(&def)).unwrap().moduleRef;
        drop(def);
        let (tx, rx) = std::sync::mpsc::channel();
        let clone = c.clone();
        std::thread::spawn(move || {
            if replace {
                block_on(clone.replaceModule(&first(), &second())).unwrap();
            } else {
                clone.removeModules(&[m]);
            }
            tx.send(()).unwrap();
        });
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .expect("drop reentered mutation lock");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(
            c.getModules()
                .values()
                .iter()
                .any(|m| m.metatype() == &InjectionToken::of::<Third>())
        );
    }
}

#[test]
fn custom_enhancer_retains_subtype_without_implicit_host_link() {
    use crate::constants::EnhancerSubtype;
    use crate::injector::instance_wrapper::Scope;
    use crate::injector::module::ProviderRegistration;
    struct Host;
    let c = NestContainer::default();
    let module = block_on(c.addModule(&first())).unwrap().moduleRef;
    let host = NativeProvider::new(ProviderRegistration::class::<Host>(
        "Host",
        Scope::DEFAULT,
        None,
    ));
    let host_key = host.registration.token.clone();
    c.addController(host, &module.token()).unwrap();
    let key = c
        .add_provider_with_subtype(value(), &module.token(), Some(EnhancerSubtype::Guard))
        .unwrap();
    assert_eq!(
        module.getProviderByKey(&key).unwrap().enhancer_subtype(),
        Some(EnhancerSubtype::Guard)
    );
    let wrapper = c
        .add_injectable_with_subtype(
            value(),
            &module.token(),
            Some(&host_key),
            Some(EnhancerSubtype::Pipe),
        )
        .unwrap();
    assert_eq!(wrapper.enhancer_subtype(), Some(EnhancerSubtype::Pipe));
    let host = module
        .getWrapper(
            &host_key,
            crate::injector::module::HostCollection::Controllers,
        )
        .unwrap();
    assert!(
        !host.getEnhancersMetadata()
            .iter()
            .any(|w| Arc::ptr_eq(w, &wrapper))
    );
}

#[test]
fn scanner_rolls_back_dynamic_children_on_error_and_preserves_override() {
    use crate::{
        interfaces::module_override_interface::ModuleOverride, scanner::DependenciesScanner,
    };
    let c = Arc::new(NestContainer::default());
    let scanner = DependenciesScanner::new(c.clone());
    let mut root = ModuleMetadata::new::<First>("Root");
    root.imports = vec![
        second(),
        ModuleDefinition::Forward(ForwardReference::optional(|| Ok(None))),
    ];
    let def = ModuleDefinition::dynamic_module(root);
    assert!(block_on(scanner.scanForModules(&def, &[])).is_err());
    assert!(c.getModules().is_empty());
    let mut root = ModuleMetadata::new::<First>("Root");
    root.imports = vec![second()];
    let def = ModuleDefinition::dynamic_module(root);
    let mods = block_on(scanner.scanForModules(
        &def,
        &[ModuleOverride {
            moduleToReplace: second(),
            newModule: third(),
        }],
    ))
    .unwrap();
    assert_eq!(
        mods.iter().map(|m| m.name()).collect::<Vec<_>>(),
        ["Root", "Third"]
    );
    assert_eq!(c.getModules().len(), 2);
}

#[test]
fn clear_removes_unattached_dynamic_metadata_and_core_registration() {
    let c = NestContainer::default();
    block_on(c.addDynamicMetadata(
        "unattached",
        Arc::new(ModuleMetadata::new::<First>("First")),
    ))
    .unwrap();
    let core = Module::new::<Third>("Core");
    c.registerCoreModuleRef(core.clone());
    c.addGlobalModule(core);
    c.clear();
    assert!(c.getInternalCoreModuleRef().is_none());
    assert!(c.getDynamicMetadataByToken("unattached").is_none());
    let module = block_on(c.addModule(&second())).unwrap().moduleRef;
    c.bindGlobalScope();
    assert!(module.imports().is_empty());
}

#[test]
fn concurrent_dynamic_imports_are_published_once_and_all_present() {
    let c = Arc::new(NestContainer::default());
    let mut md = ModuleMetadata::new::<First>("Root");
    md.imports.push(second());
    let definition = ModuleDefinition::dynamic_module(md);
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let results = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let c = c.clone();
                let barrier = barrier.clone();
                let def = definition.clone();
                scope.spawn(move || {
                    barrier.wait();
                    block_on(c.addModule(&def)).unwrap()
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results.iter().filter(|r| r.inserted).count(), 1);
    assert!(
        results
            .iter()
            .all(|r| Arc::ptr_eq(&r.moduleRef, &results[0].moduleRef))
    );
    assert_eq!(c.getModules().len(), 2);
}

#[test]
fn dynamic_global_children_bind_before_parent() {
    let container = NestContainer::default();
    let target = block_on(container.addModule(&first())).unwrap().moduleRef;
    let mut parent = ModuleMetadata::new::<Second>("Parent");
    let mut child = ModuleMetadata::new::<Third>("Child");
    child.global = true;
    parent.global = true;
    parent.imports.push(ModuleDefinition::dynamic_module(child));
    block_on(container.addDynamicModules(&[ModuleDefinition::dynamic_module(parent)])).unwrap();
    container.bindGlobalsToImports(&target);
    assert_eq!(target.imports().iter().map(|m| m.name().to_owned()).collect::<Vec<_>>(), ["Child", "Parent"]);
}

#[test]
fn reflected_entry_watermark_uses_class_level_metadata() {
    let container = NestContainer::default();
    let target = block_on(container.addModule(&first())).unwrap().moduleRef;
    let mut provider = NativeProvider::new(crate::injector::module::ProviderRegistration::class::<Second>(
        "Second", crate::injector::instance_wrapper::Scope::DEFAULT, None,
    ));
    provider.metadata.push(nest_common::NativeMetadataEntry {
        key: nest_common::constants::ENTRY_PROVIDER_WATERMARK.into(),
        method: None,
        value: nest_common::MetadataValue::Bool(true),
    });
    let key = container.addProvider(provider, &target.token()).unwrap();
    assert_eq!(target.entryProviders()[0].token, key);
}
