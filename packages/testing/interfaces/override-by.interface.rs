use super::OverrideByFactoryOptions;
use crate::TestingModuleBuilder;
use nest_core::{
    injector::instance_wrapper::{
        InjectionToken, Instance, NativeConstructor, Provider, ProviderOverride,
    },
    interfaces::module_definition_interface::NativeInjectable,
    nest_factory::BootstrapOverride,
};
pub struct OverrideBy {
    pub(crate) builder: TestingModuleBuilder,
    pub(crate) token: InjectionToken,
    pub(crate) isProvider: bool,
}
impl OverrideBy {
    fn useProvider(mut self, provider: impl Into<ProviderOverride>) -> TestingModuleBuilder {
        let replacement = BootstrapOverride {
            token: self.token,
            provider: provider.into(),
            isProvider: self.isProvider,
        };
        self.builder.overrides.providers.retain(|override_| {
            override_.token != replacement.token || override_.isProvider != replacement.isProvider
        });
        self.builder.overrides.providers.push(replacement);
        self.builder
    }
    pub fn useValue(self, value: Instance) -> TestingModuleBuilder {
        self.useProvider(Provider::Value(value))
    }
    pub fn useClass<T: NativeInjectable>(self) -> TestingModuleBuilder {
        self.useProvider(T::provider())
    }
    pub fn useExisting(self, token: InjectionToken) -> TestingModuleBuilder {
        self.useProvider(Provider::Existing(token))
    }
    pub fn useFactory(self, options: OverrideByFactoryOptions) -> TestingModuleBuilder {
        let inject = options
            .inject
            .iter()
            .map(|dependency| dependency.token.clone())
            .collect();
        let constructor = NativeConstructor {
            dependencies: options.inject,
            properties: Vec::new(),
            factory: options.factory,
        };
        self.useProvider(
            ProviderOverride::from(Provider::Factory { inject }).with_constructor(constructor),
        )
    }
}
