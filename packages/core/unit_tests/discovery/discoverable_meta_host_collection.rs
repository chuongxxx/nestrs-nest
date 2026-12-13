use crate::{
    discovery::{
        DiscoveryService,
        discoverable_meta_host_collection::DiscoverableMetaHostCollection as Collection,
        discovery_service::{DiscoveryOptions, FilterByMetadataKey},
    },
    injector::{
        instance_wrapper::{InjectionToken, Provider, Scope},
        module::{Module, ProviderRegistration},
        modules_container::ModulesContainer,
    },
    services::{
        Reflector,
        reflector_service::{MetadataTarget, MetadataValue},
    },
};
use std::{any::TypeId, sync::Arc};
struct App;
struct Worker;
struct Actual;
#[test]
fn factory_metadata_uses_resolved_instance_not_injection_token() {
    let container = ModulesContainer::new();
    let module = Module::new::<App>("App");
    container.set("app", module.clone());
    let token = InjectionToken::of::<Worker>();
    module.addProvider(ProviderRegistration::custom(
        token.clone(),
        "factory",
        Provider::Factory { inject: vec![] },
    ));
    Collection::addClassMetaHostLink(TypeId::of::<Worker>(), "factory-token-only");
    Collection::addClassMetaHostLink(TypeId::of::<Actual>(), "actual-value");
    assert!(Collection::getProvidersByMetaKey(&container, "factory-token-only").is_empty());
    let wrapper = module.getProviderByKey(&token).unwrap();
    wrapper.set_instance(Arc::new(Actual));
    assert!(Collection::getProvidersByMetaKey(&container, "factory-token-only").is_empty());
    assert_eq!(
        Collection::getProvidersByMetaKey(&container, "actual-value").len(),
        1
    );
    container.delete("app");
    assert!(Collection::getProvidersByMetaKey(&container, "actual-value").is_empty());
}
#[test]
fn runtime_discovery_metadata_isolated_between_applications() {
    let a = Arc::new(ModulesContainer::new());
    let b = Arc::new(ModulesContainer::new());
    for container in [&a, &b] {
        let m = Module::new::<App>("App");
        m.addProvider(ProviderRegistration::class::<Worker>(
            "Worker",
            Scope::DEFAULT,
            None,
        ));
        container.set("app", m);
    }
    let r1 = Arc::new(Reflector::new());
    let r2 = Arc::new(Reflector::new());
    let d1 = DiscoveryService::new(&a, r1.clone());
    let d2 = DiscoveryService::new(&b, r2.clone());
    let decorator = DiscoveryService::createDecorator();
    let options = DiscoveryOptions::Metadata(FilterByMetadataKey {
        metadataKey: decorator.KEY.clone(),
    });
    decorator.apply(
        &r1,
        MetadataTarget::class::<Worker>(),
        Some(MetadataValue::String("one".into())),
    );
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let options = options.clone();
            let d1 = &d1;
            let d2 = &d2;
            scope.spawn(move || {
                assert_eq!(d1.getProviders(options.clone(), None).len(), 1);
                assert!(d2.getProviders(options, None).is_empty());
            });
        }
    });
    decorator.apply(
        &r2,
        MetadataTarget::class::<Worker>(),
        Some(MetadataValue::String("two".into())),
    );
    assert_eq!(
        d2.getMetadataByDecorator(&decorator, &d2.getProviders(options, None)[0], None),
        Some(MetadataValue::String("two".into()))
    );
}

#[test]
fn metadata_index_replaces_by_wrapper_id_and_removes_all_keys() {
    let m = Module::new::<App>("App");
    let t = m.addProvider(ProviderRegistration::class::<Worker>("Worker", Scope::DEFAULT, None));
    let worker = m.getProviderByKey(&t).unwrap();
    let mut index = Default::default();
    Collection::insertByMetaKey("first", worker.clone(), &mut index);
    Collection::insertByMetaKey("second", worker.clone(), &mut index);
    Collection::insertByMetaKey("first", worker.clone(), &mut index);
    assert_eq!(index["first"].len(), 1);
    assert_eq!(index.len(), 2);
    Collection::removeInstanceWrappers(&mut index, &[worker]);
    assert!(index.is_empty());
}
