use super::{
    constants::{DEFAULT_FACTORY_CLASS_METHOD_KEY, DEFAULT_METHOD_KEY},
    interfaces::{
        ConfigurableModuleClass, ConfigurableModuleHost,
        configurable_module_cls::DefinitionTransform,
    },
    utils::generateOptionsInjectionToken,
};
use crate::{
    DynamicModule, InjectionToken, ModuleMetadata, NativeModule,
    interfaces::modules::ConfigurableModuleMetadata,
};
use std::{
    marker::PhantomData,
    sync::{Arc, OnceLock},
};

#[derive(Clone, Default)]
pub struct ConfigurableModuleBuilderOptions {
    pub optionsInjectionToken: Option<InjectionToken>,
    pub moduleName: Option<String>,
    pub alwaysTransient: bool,
}
pub struct ConfigurableModuleBuilder<T, E = (), M: ConfigurableModuleMetadata = ModuleMetadata> {
    module: M,
    options: ConfigurableModuleBuilderOptions,
    token: Arc<OnceLock<InjectionToken>>,
    method: String,
    factoryMethod: String,
    extras: E,
    transform: DefinitionTransform<M, E>,
    optionsType: PhantomData<fn(T)>,
}
// T describes the options accepted at registration. Branching a builder never
// copies a T, so factories can also return non-Clone configuration values.
impl<T, E: Clone, M: ConfigurableModuleMetadata> Clone for ConfigurableModuleBuilder<T, E, M> {
    fn clone(&self) -> Self {
        Self {
            module: self.module.clone(),
            options: self.options.clone(),
            token: self.token.clone(),
            method: self.method.clone(),
            factoryMethod: self.factoryMethod.clone(),
            extras: self.extras.clone(),
            transform: self.transform.clone(),
            optionsType: PhantomData,
        }
    }
}
impl<T> ConfigurableModuleBuilder<T> {
    pub fn new<M: ConfigurableModuleMetadata>(
        module: M,
        options: ConfigurableModuleBuilderOptions,
    ) -> ConfigurableModuleBuilder<T, (), M> {
        ConfigurableModuleBuilder {
            module,
            options,
            token: Arc::new(OnceLock::new()),
            method: DEFAULT_METHOD_KEY.into(),
            factoryMethod: DEFAULT_FACTORY_CLASS_METHOD_KEY.into(),
            extras: (),
            transform: Arc::new(|definition, _| definition),
            optionsType: PhantomData,
        }
    }
    pub fn forModule<M: NativeModule>(
        options: ConfigurableModuleBuilderOptions,
    ) -> Result<Self, String> {
        match M::definition() {
            DynamicModule::Static(module) | DynamicModule::Dynamic(module) => {
                Ok(Self::new((*module).clone(), options))
            }
            DynamicModule::Forward(_) => {
                Err("configurable module requires a module definition".into())
            }
        }
    }
}
impl<T, E, M: ConfigurableModuleMetadata> ConfigurableModuleBuilder<T, E, M> {
    pub fn setExtrasOnly<A>(self, extras: A) -> ConfigurableModuleBuilder<T, A, M> {
        self.setExtras(extras, |module, _| module)
    }
    pub fn setExtras<A>(
        self,
        extras: A,
        transformDefinition: impl Fn(M, &A) -> M + Send + Sync + 'static,
    ) -> ConfigurableModuleBuilder<T, A, M> {
        ConfigurableModuleBuilder {
            module: self.module,
            options: self.options,
            token: self.token,
            method: self.method,
            factoryMethod: self.factoryMethod,
            extras,
            transform: Arc::new(transformDefinition),
            optionsType: PhantomData,
        }
    }
    pub fn setClassMethodName(mut self, name: impl Into<String>) -> Self {
        self.method = name.into();
        self
    }
    pub fn setFactoryMethodName(mut self, name: impl Into<String>) -> Self {
        self.factoryMethod = name.into();
        self
    }
    pub fn build(&self) -> ConfigurableModuleHost<T, E, M>
    where
        E: Clone,
    {
        let optionsToken = self
            .token
            .get_or_init(|| {
                self.options
                    .optionsInjectionToken
                    .clone()
                    .unwrap_or_else(|| {
                        self.options
                            .moduleName
                            .as_deref()
                            .filter(|name| !name.is_empty())
                            .map(constructInjectionTokenString)
                            .unwrap_or_else(generateOptionsInjectionToken)
                    })
            })
            .clone();
        ConfigurableModuleHost {
            MODULE_OPTIONS_TOKEN: optionsToken.clone(),
            ConfigurableModuleClass: ConfigurableModuleClass {
                module: self.module.clone(),
                optionsToken,
                method: self.method.clone(),
                factoryMethod: self.factoryMethod.clone(),
                extras: self.extras.clone(),
                transform: self.transform.clone(),
                alwaysTransient: self.options.alwaysTransient,
                optionsType: PhantomData,
            },
        }
    }
}
fn constructInjectionTokenString(name: &str) -> InjectionToken {
    let mut token = String::new();
    for (index, character) in name.trim_matches(crate::utils::shared::isJsWhitespace).chars().enumerate() {
        if index > 0 && character.is_ascii_uppercase() {
            token.push('_');
        }
        token.extend(character.to_uppercase());
    }
    token.push_str("_MODULE_OPTIONS");
    InjectionToken::named(token)
}
