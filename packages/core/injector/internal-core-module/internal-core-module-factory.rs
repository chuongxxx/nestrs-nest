use super::internal_core_module::InternalCoreModule;
use crate::{
    helpers::http_adapter_host::HttpAdapterHost,
    injector::container::NestContainer,
    injector::instance_wrapper::InjectionToken,
    inspector::initialize_on_preview_allowlist::InitializeOnPreviewAllowlist,
    interfaces::module_definition_interface::{ModuleDefinition, NativeProvider},
};
use std::sync::Arc;
pub struct InternalCoreModuleFactory;
impl InternalCoreModuleFactory {
    pub fn create(container: &Arc<NestContainer>) -> ModuleDefinition {
        Self::create_with_overrides(container, &[])
    }
    pub(crate) fn create_with_overrides(
        container: &Arc<NestContainer>,
        overrides: &[crate::interfaces::module_override_interface::ModuleOverride],
    ) -> ModuleDefinition {
        InitializeOnPreviewAllowlist::add(std::any::TypeId::of::<InternalCoreModule>());
        use crate::helpers::external_context_creator::ExternalContextCreator;
        use crate::injector::{
            instance_wrapper::{Instance, NativeConstructor, Provider},
            lazy_module_loader::LazyModuleLoader,
            module::ProviderRegistration,
            modules_container::ModulesContainer,
        };
        use crate::inspector::SerializedGraph;
        use std::sync::Weak;

        // Providers capture a weak handle so retaining a module definition
        // cannot keep the whole application and its providers alive.
        fn factory<T: Send + Sync + 'static>(
            container: &Arc<NestContainer>,
            name: &str,
            create: impl Fn(&Arc<NestContainer>) -> Arc<T> + Send + Sync + 'static,
        ) -> NativeProvider {
            let owner = Arc::downgrade(container);
            NativeProvider::new(ProviderRegistration::custom(
                InjectionToken::of::<T>(), name, Provider::Factory { inject: vec![] },
            )).with_constructor(NativeConstructor::sync(vec![], move |_| {
                let owner = owner.upgrade().ok_or("container dropped")?;
                Ok(create(&owner) as Instance)
            }))
        }
        let overrides = overrides.to_vec();
        InternalCoreModule::registerWithReflector(
            vec![
                factory(container, "ExternalContextCreator", |c| Arc::new(ExternalContextCreator::fromContainer(c))),
                factory::<Weak<ModulesContainer>>(container, "ModulesContainer", |c| Arc::new(Arc::downgrade(&c.getModules()))),
                factory::<HttpAdapterHost>(container, "HttpAdapterHost", |c| c.getHttpAdapterHostRef()),
                factory(container, "LazyModuleLoader", move |c| Arc::new(LazyModuleLoader::with_overrides(
                    c, std::thread::available_parallelism().map_or(1, usize::from), overrides.clone(),
                ))),
                factory::<SerializedGraph>(container, "SerializedGraph", |c| c.serializedGraph()),
            ],
            Arc::new(crate::services::Reflector::with_container(container)),
        )
    }
}
