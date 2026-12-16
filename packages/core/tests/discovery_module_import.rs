use nest_core::{
    Injectable, Module, NestFactory, NestFactoryOptions,
    discovery::{DiscoveryModule, DiscoveryService, discovery_service::DiscoveryOptions},
    injector::instance_wrapper::InjectionToken,
    interfaces::{ModuleDefinition, NativeModule},
};
use std::sync::Arc;

struct FeatureService {
    discovery: Arc<DiscoveryService>,
}

#[Injectable]
impl FeatureService {
    fn new(discovery: Arc<DiscoveryService>) -> Self {
        Self { discovery }
    }
}

#[Module(imports = [DiscoveryModule], providers = [FeatureService])]
#[derive(Default)]
struct DirectImportModule;

#[tokio::test]
async fn discovery_module_can_be_imported_by_type_and_injected() {
    let app = NestFactory::createApplicationContext(
        &DirectImportModule::definition(),
        NestFactoryOptions::default(),
    )
    .await
    .unwrap();
    let service = app
        .get(&InjectionToken::of::<FeatureService>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<FeatureService>()
        .unwrap();
    let providers = service
        .discovery
        .tryGetProviders(DiscoveryOptions::All, None)
        .unwrap();
    assert!(
        providers
            .iter()
            .filter_map(|wrapper| wrapper.instance())
            .any(|instance| {
                instance
                    .downcast::<FeatureService>()
                    .is_ok_and(|resolved| Arc::ptr_eq(&resolved, &service))
            })
    );
    app.close(None).await.unwrap();
}

#[test]
fn explicit_definition_still_resolves_to_the_same_static_module() {
    let ModuleDefinition::Static(typed) = <DiscoveryModule as NativeModule>::definition() else {
        panic!("DiscoveryModule must remain static");
    };
    let ModuleDefinition::Static(explicit) = DiscoveryModule::definition() else {
        panic!("definition() must remain supported");
    };
    assert_eq!(typed.exports, explicit.exports);
    assert!(
        typed
            .exports
            .contains(&InjectionToken::of::<DiscoveryService>())
    );
}
