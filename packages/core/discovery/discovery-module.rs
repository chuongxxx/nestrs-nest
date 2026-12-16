use super::discovery_service::DiscoveryService;
use crate::{
    MetadataScanner,
    injector::{
        instance_wrapper::{DependencySpec, InjectionToken, Instance, NativeConstructor, Provider},
        module::ProviderRegistration,
        modules_container::ModulesContainer,
    },
    interfaces::{ModuleDefinition, ModuleMetadata, NativeModule, NativeProvider},
    services::Reflector,
};
use std::sync::{Arc, Weak};
#[derive(Default)]
pub struct DiscoveryModule;
impl DiscoveryModule {
    // Keep the expression-style API compatible with existing applications.
    pub fn definition() -> ModuleDefinition {
        <Self as NativeModule>::definition()
    }
}
impl NativeModule for DiscoveryModule {
    fn definition() -> ModuleDefinition {
        let mut metadata = ModuleMetadata::new::<Self>("DiscoveryModule");
        let deps = vec![
            DependencySpec::required(InjectionToken::of::<Weak<ModulesContainer>>()),
            DependencySpec::required(InjectionToken::of::<Reflector>()),
        ];
        let discovery = NativeProvider::new(ProviderRegistration::custom(
            InjectionToken::of::<DiscoveryService>(),
            "DiscoveryService",
            Provider::Factory {
                inject: deps.iter().map(|d| d.token.clone()).collect(),
            },
        ))
        .with_constructor(NativeConstructor::sync(deps, |args| {
            let modules = args[0]
                .clone()
                .ok_or("modules unavailable")?
                .downcast::<Weak<ModulesContainer>>()
                .map_err(|_| "wrong modules type")?
                .upgrade()
                .ok_or("container dropped")?;
            let reflector = args[1]
                .clone()
                .ok_or("reflector unavailable")?
                .downcast::<Reflector>()
                .map_err(|_| "wrong reflector type")?;
            Ok(Arc::new(DiscoveryService::new(&modules, reflector)) as Instance)
        }));
        metadata.providers = vec![
            NativeProvider::value(
                InjectionToken::of::<MetadataScanner>(),
                "MetadataScanner",
                Arc::new(MetadataScanner::new()),
            ),
            discovery,
        ];
        metadata.exports = vec![
            InjectionToken::of::<MetadataScanner>(),
            InjectionToken::of::<DiscoveryService>(),
        ];
        ModuleDefinition::static_module(metadata)
    }
}
