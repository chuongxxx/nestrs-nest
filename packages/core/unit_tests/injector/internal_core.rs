use crate::{
    helpers::{
        external_context_creator::ExternalContextCreator, http_adapter_host::HttpAdapterHost,
    },
    injector::{
        ContextId, INQUIRER, LazyModuleLoader, ModuleRef, ModulesContainer, NestContainer,
        constants::{CONTROLLER_ID_KEY, STATIC_CONTEXT},
        helpers::is_debug_mode_util::{debug_mode_for_value, isDebugMode},
        inquirer::inquirer_providers::inquirerProvider,
        instance_wrapper::{InjectionToken, Provider, Scope},
        internal_core_module::{
            InternalCoreModule, internal_core_module_factory::InternalCoreModuleFactory,
        },
        internal_providers_storage::InternalProvidersStorage,
        lazy_module_loader::lazy_module_loader_options_interface::LazyModuleLoaderLoadOptions,
    },
    inspector::{SerializedGraph, initialize_on_preview_allowlist::InitializeOnPreviewAllowlist},
    interfaces::{ModuleDefinition, ModuleMetadata, NativeProvider},
    services::Reflector,
    unit_tests::support::executor::block_on,
};
use std::{
    any::TypeId,
    collections::HashSet,
    ffi::OsStr,
    sync::{Arc, Weak},
};

#[test]
fn internal_core_factory_exports_live_container_services_and_weak_handles() {
    let container = Arc::new(NestContainer::default());
    let weak = Arc::downgrade(&container);
    let ModuleDefinition::Dynamic(metadata) = InternalCoreModuleFactory::create(&container) else {
        panic!("expected dynamic internal module")
    };
    assert!(metadata.global);
    assert_eq!(
        metadata.module.registration.token,
        InjectionToken::of::<InternalCoreModule>()
    );
    assert!(InitializeOnPreviewAllowlist::has(TypeId::of::<
        InternalCoreModule,
    >()));
    let keys: HashSet<_> = metadata
        .providers
        .iter()
        .map(|p| p.registration.token.clone())
        .collect();
    assert_eq!(keys, metadata.exports.iter().cloned().collect());
    assert_eq!(keys.len(), 9);
    let value = |token: InjectionToken| {
        let provider = metadata
            .providers
            .iter()
            .find(|p| p.registration.token == token)
            .unwrap();
        match &provider.registration.provider {
            Provider::Value(value) if token == InjectionToken::of::<Reflector>() => value.clone(),
            Provider::Factory { inject } => {
                assert!(inject.is_empty());
                block_on((provider.constructor.as_ref().unwrap().factory)(vec![])).unwrap()
            }
            _ => panic!("expected internal factory"),
        }
    };
    let host = value(InjectionToken::of::<HttpAdapterHost>())
        .downcast::<HttpAdapterHost>()
        .unwrap();
    assert!(Arc::ptr_eq(&host, &container.getHttpAdapterHostRef()));
    let graph = value(InjectionToken::of::<SerializedGraph>())
        .downcast::<SerializedGraph>()
        .unwrap();
    assert!(Arc::ptr_eq(&graph, &container.serializedGraph()));
    let modules = value(InjectionToken::of::<Weak<ModulesContainer>>())
        .downcast::<Weak<ModulesContainer>>()
        .unwrap();
    assert!(Arc::ptr_eq(
        &modules.upgrade().unwrap(),
        &container.getModules()
    ));
    let loader = value(InjectionToken::of::<LazyModuleLoader>())
        .downcast::<LazyModuleLoader>()
        .unwrap();
    assert!(value(InjectionToken::of::<ExternalContextCreator>()).is::<ExternalContextCreator>());
    assert!(value(InjectionToken::of::<Reflector>()).is::<Reflector>());
    drop(container);
    assert!(weak.upgrade().is_none());
    assert!(modules.upgrade().is_none());
    let result = block_on(loader.load(
        || async {
            Ok(ModuleDefinition::static_module(ModuleMetadata::new::<u8>(
                "Dropped",
            )))
        },
        Default::default(),
    ));
    assert_eq!(result.err().unwrap(), "container dropped");
}
#[test]
fn internal_core_register_exports_extra_and_preserves_builtin_alias_and_scopes() {
    let extra = NativeProvider::value(InjectionToken::named("extra"), "extra", Arc::new(42u32));
    let ModuleDefinition::Dynamic(m) = InternalCoreModule::register(vec![extra]) else {
        unreachable!()
    };
    assert!(m.global);
    assert_eq!(m.providers.len(), 5);
    let lookup = |t: InjectionToken| {
        &m.providers
            .iter()
            .find(|p| p.registration.token == t)
            .unwrap()
            .registration
    };
    assert!(
        matches!(&lookup(InjectionToken::named("Reflector")).provider, Provider::Existing(t) if *t == InjectionToken::of::<Reflector>())
    );
    assert_eq!(
        lookup(InjectionToken::named(crate::router::REQUEST)).scope,
        Scope::REQUEST
    );
    assert_eq!(
        lookup(InjectionToken::named(INQUIRER)).scope,
        Scope::TRANSIENT
    );
    assert!(m.exports.contains(&InjectionToken::named("extra")));
}
#[test]
fn internal_provider_storage_updates_same_host_and_isolates_containers() {
    let first = InternalProvidersStorage::new();
    let other = InternalProvidersStorage::new();
    let host = first.httpAdapterHost();
    assert!(Arc::ptr_eq(&host, &first.httpAdapterHost()));
    assert!(!Arc::ptr_eq(&host, &other.httpAdapterHost()));
    assert!(first.httpAdapter().is_none());
    let adapter = Arc::new(1u64);
    first.set_httpAdapter(adapter.clone());
    assert!(Arc::ptr_eq(
        &first.httpAdapter().unwrap().downcast::<u64>().unwrap(),
        &adapter
    ));
    let next = Arc::new(2u64);
    first.set_httpAdapter(next.clone());
    assert!(Arc::ptr_eq(
        &host.httpAdapter().unwrap().downcast::<u64>().unwrap(),
        &next
    ));
    assert!(other.httpAdapter().is_none());
}
#[test]
fn debug_mode_matches_nonempty_environment_value_not_boolean_parsing() {
    for (value, expected) in [
        (None, false),
        (Some(""), false),
        (Some("0"), true),
        (Some("false"), true),
        (Some(" "), true),
        (Some("yes"), true),
    ] {
        assert_eq!(debug_mode_for_value(value.map(OsStr::new)), expected);
    }
    assert_eq!(
        isDebugMode(),
        std::env::var_os("NEST_DEBUG").is_some_and(|v| !v.is_empty())
    );
}
#[test]
fn injector_constants_contracts_and_native_inquirer_registration() {
    assert_eq!(CONTROLLER_ID_KEY, "CONTROLLER_ID");
    assert_eq!(INQUIRER, "INQUIRER");
    assert_eq!(STATIC_CONTEXT.id, 1);
    assert_eq!(STATIC_CONTEXT.clone(), *STATIC_CONTEXT);
    let fresh = ContextId::new();
    assert_ne!(fresh, *STATIC_CONTEXT);
    assert_ne!(fresh.id, 1);
    assert!(LazyModuleLoaderLoadOptions::default().logger);
    let descriptor = inquirerProvider();
    assert_eq!(
        descriptor.registration.token,
        InjectionToken::named(INQUIRER)
    );
    assert_eq!(descriptor.registration.scope, Scope::TRANSIENT);
    assert!(
        matches!(descriptor.registration.provider, Provider::Factory { inject } if inject.is_empty())
    );
    // Compile-time barrel and trait contract.
    fn send_sync<T: Send + Sync>() {}
    send_sync::<ModuleRef>();
    send_sync::<LazyModuleLoader>();
    send_sync::<NestContainer>();
}
