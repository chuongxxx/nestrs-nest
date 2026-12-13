use crate::{
    injector::{
        instance_wrapper::{InjectionToken, Provider},
        module::ProviderRegistration,
    },
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
    services::Reflector,
};
use std::sync::Arc;
#[derive(Default)]
pub struct InternalCoreModule;
impl InternalCoreModule {
    pub fn register(providers: Vec<NativeProvider>) -> ModuleDefinition {
        Self::registerWithReflector(providers, Arc::new(Reflector::new()))
    }
    pub(crate) fn registerWithReflector(
        providers: Vec<NativeProvider>,
        reflector: Arc<Reflector>,
    ) -> ModuleDefinition {
        let mut metadata = ModuleMetadata::new::<Self>("InternalCoreModule");
        metadata.global = true;
        metadata.providers = vec![
            NativeProvider::value(InjectionToken::of::<Reflector>(), "Reflector", reflector),
            NativeProvider::new(ProviderRegistration::custom(
                InjectionToken::named("Reflector"),
                "Reflector",
                Provider::Existing(InjectionToken::of::<Reflector>()),
            )),
            crate::router::request::request_providers::requestProvider(),
            crate::injector::inquirer::inquirer_providers::inquirerProvider(),
        ];
        metadata.providers.extend(providers);
        metadata.exports = metadata
            .providers
            .iter()
            .map(|p| p.registration.token.clone())
            .collect();
        ModuleDefinition::dynamic_module(metadata)
    }
}
