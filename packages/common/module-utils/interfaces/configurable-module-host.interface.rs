use super::ConfigurableModuleClass;
use crate::{InjectionToken, ModuleMetadata, interfaces::modules::ConfigurableModuleMetadata};
pub struct ConfigurableModuleHost<T, E = (), M: ConfigurableModuleMetadata = ModuleMetadata> {
    pub ConfigurableModuleClass: ConfigurableModuleClass<T, E, M>,
    pub MODULE_OPTIONS_TOKEN: InjectionToken,
}

/// Type-only members. Unlike a runtime proxy these cannot be read as values.
#[allow(non_camel_case_types)]
pub trait ConfigurableModuleTypes {
    type OPTIONS_TYPE;
    type ASYNC_OPTIONS_TYPE;
    type OptionsFactoryInterface;
}
impl<T, E, M: ConfigurableModuleMetadata> ConfigurableModuleTypes
    for ConfigurableModuleHost<T, E, M>
{
    type OPTIONS_TYPE = (T, Option<E>);
    type ASYNC_OPTIONS_TYPE = (
        super::ConfigurableModuleAsyncOptions<T, M::Definition>,
        Option<E>,
    );
    type OptionsFactoryInterface = super::ConfigurableModuleOptionsFactory<T>;
}
