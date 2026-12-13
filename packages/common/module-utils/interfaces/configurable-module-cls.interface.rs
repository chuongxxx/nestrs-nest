use super::ConfigurableModuleAsyncOptions;
use crate::{
    FactoryProvider, InjectionToken, Instance, ModuleMetadata, Provider, Scope,
    interfaces::modules::ConfigurableModuleMetadata,
    module_utils::{constants::CONFIGURABLE_MODULE_ID, utils::getInjectionProvidersForDependencies},
    utils::random_string_generator::randomStringGenerator,
};
use std::{marker::PhantomData, sync::Arc};

pub(crate) type DefinitionTransform<M, E> = Arc<dyn Fn(M, &E) -> M + Send + Sync>;
/// A typed implementation of the named factory selected by setFactoryMethodName.
/// The module owns the name, so the caller never repeats it at registration.
pub trait ModuleOptionsFactory<T>: Send + Sync + 'static {
    fn create(self: Arc<Self>, method: String) -> impl Future<Output = Result<T, String>> + Send;
}
pub struct ConfigurableModuleClass<T, E = (), M: ConfigurableModuleMetadata = ModuleMetadata> {
    pub(crate) module: M,
    pub(crate) optionsToken: InjectionToken,
    pub(crate) method: String,
    pub(crate) factoryMethod: String,
    pub(crate) extras: E,
    pub(crate) transform: DefinitionTransform<M, E>,
    pub(crate) alwaysTransient: bool,
    pub(crate) optionsType: PhantomData<fn(T)>,
}
impl<T: Send + Sync + 'static, E, M: ConfigurableModuleMetadata> ConfigurableModuleClass<T, E, M> {
    pub fn register(&self, options: T) -> M::Definition {
        self.registerWithExtras(options, &self.extras)
    }
    pub fn registerWithExtras(&self, options: T, extras: &E) -> M::Definition {
        let mut module = self.module.clone();
        module.addProviders(vec![Provider::value(
            self.optionsToken.clone(),
            "ModuleOptions",
            Arc::new(options),
        )]);
        self.finish(module, extras)
    }
    pub fn registerAsync(
        &self,
        options: ConfigurableModuleAsyncOptions<T, M::Definition>,
    ) -> M::Definition {
        self.registerAsyncWithExtras(options, &self.extras)
    }
    pub fn registerAsyncWithExtras(
        &self,
        options: ConfigurableModuleAsyncOptions<T, M::Definition>,
        extras: &E,
    ) -> M::Definition {
        let mut module = self.module.clone();
        module.addImports(options.imports);
        let dependencies = getInjectionProvidersForDependencies(
            &options.provideInjectionTokensFrom,
            &options.inject,
        );
        let mut providers = Vec::new();
        let factory = options.useFactory;
        providers.push(
            FactoryProvider {
                provide: self.optionsToken.clone(),
                inject: options.inject,
                useFactory: Arc::new(move |args| {
                    let factory = factory.clone();
                    Box::pin(async move { Ok(Arc::new(factory(args).await?) as Instance) })
                }),
                scope: Scope::DEFAULT,
                durable: None,
            }
            .intoProvider("ModuleOptions"),
        );
        providers.extend(dependencies);
        providers.extend(options.providers);
        module.addProviders(providers);
        self.finish(module, extras)
    }
    fn finish(&self, mut module: M, extras: &E) -> M::Definition {
        if self.alwaysTransient {
            let id = randomStringGenerator();
            module.setDynamicFingerprint(&id);
            module.addProviders(vec![Provider::value(
                InjectionToken::named(CONFIGURABLE_MODULE_ID),
                CONFIGURABLE_MODULE_ID,
                Arc::new(id),
            )]);
        }
        (self.transform)(module, extras).intoDynamic()
    }
    pub fn call(&self, method: &str, options: T) -> Result<M::Definition, String> {
        if method != self.method {
            return Err(format!("unknown module method {method}"));
        }
        Ok(self.register(options))
    }
    pub fn callAsync(
        &self,
        method: &str,
        options: ConfigurableModuleAsyncOptions<T, M::Definition>,
    ) -> Result<M::Definition, String> {
        if method != self.asyncMethodName() {
            return Err(format!("unknown async module method {method}"));
        }
        Ok(self.registerAsync(options))
    }
    pub fn useExisting<F: ModuleOptionsFactory<T>>(
        &self,
        token: InjectionToken,
    ) -> ConfigurableModuleAsyncOptions<T, M::Definition> {
        let name = self.factoryMethod.clone();
        ConfigurableModuleAsyncOptions::useExisting::<F, _, _>(token, move |provider| {
            provider.create(name.clone())
        })
    }
    pub fn useClass<F: ModuleOptionsFactory<T> + crate::NativeInjectable>(
        &self,
    ) -> ConfigurableModuleAsyncOptions<T, M::Definition> {
        let name = self.factoryMethod.clone();
        ConfigurableModuleAsyncOptions::useClass::<F, _, _>(move |provider| {
            provider.create(name.clone())
        })
    }
    pub fn forRoot(&self, options: T) -> Result<M::Definition, String> {
        self.call("forRoot", options)
    }
    pub fn forRootAsync(
        &self,
        options: ConfigurableModuleAsyncOptions<T, M::Definition>,
    ) -> Result<M::Definition, String> {
        self.callAsync("forRootAsync", options)
    }
    pub fn classMethodName(&self) -> &str {
        &self.method
    }
    pub fn asyncMethodName(&self) -> String {
        format!(
            "{}{}",
            self.method,
            crate::module_utils::constants::ASYNC_METHOD_SUFFIX
        )
    }
    pub fn factoryMethodName(&self) -> &str {
        &self.factoryMethod
    }
}
