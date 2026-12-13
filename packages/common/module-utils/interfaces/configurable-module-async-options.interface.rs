use crate::{
    DynamicModule, InjectionToken, Instance, NativeInjectable, OptionalFactoryDependency, Provider,
};
use std::{future::Future, pin::Pin, sync::Arc};
type OptionsFuture<T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send>>;
pub type ConfigurableModuleOptionsFactory<T> =
    Arc<dyn Fn(Vec<Option<Instance>>) -> OptionsFuture<T> + Send + Sync>;

pub struct ConfigurableModuleAsyncOptions<T, D = DynamicModule> {
    pub imports: Vec<D>,
    pub inject: Vec<OptionalFactoryDependency>,
    pub provideInjectionTokensFrom: Vec<Provider>,
    pub providers: Vec<Provider>,
    pub useFactory: ConfigurableModuleOptionsFactory<T>,
}

impl<T: Send + Sync + 'static, D> ConfigurableModuleAsyncOptions<T, D> {
    /// Adapt the options value while retaining the original DI graph.
    pub fn map<U: Send + Sync + 'static>(
        self,
        transform: impl Fn(T) -> U + Send + Sync + 'static,
    ) -> ConfigurableModuleAsyncOptions<U, D> {
        let factory = self.useFactory;
        let transform = Arc::new(transform);
        ConfigurableModuleAsyncOptions {
            imports: self.imports,
            inject: self.inject,
            providers: self.providers,
            provideInjectionTokensFrom: self.provideInjectionTokensFrom,
            useFactory: Arc::new(move |args| {
                let pending = factory(args);
                let transform = transform.clone();
                Box::pin(async move { Ok(transform(pending.await?)) })
            }),
        }
    }
    pub fn useFactory<F, Fut>(inject: Vec<OptionalFactoryDependency>, factory: F) -> Self
    where
        F: Fn(Vec<Option<Instance>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, String>> + Send + 'static,
    {
        Self {
            imports: Vec::new(),
            inject,
            provideInjectionTokensFrom: Vec::new(),
            providers: Vec::new(),
            useFactory: Arc::new(move |args| Box::pin(factory(args))),
        }
    }
    pub fn useExisting<C, F, Fut>(token: InjectionToken, method: F) -> Self
    where
        C: Send + Sync + 'static,
        F: Fn(Arc<C>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, String>> + Send + 'static,
    {
        let method = Arc::new(method);
        Self::useFactory(
            vec![OptionalFactoryDependency::required(token)],
            move |args| {
                let method = method.clone();
                async move {
                    let provider = args
                        .into_iter()
                        .next()
                        .flatten()
                        .ok_or("configuration provider missing")?
                        .downcast::<C>()
                        .map_err(|_| "configuration provider has incorrect type")?;
                    method(provider).await
                }
            },
        )
    }
    pub fn useClass<C, F, Fut>(method: F) -> Self
    where
        C: NativeInjectable,
        F: Fn(Arc<C>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, String>> + Send + 'static,
    {
        let provider = C::provider();
        let mut options = Self::useExisting(provider.token.clone(), method);
        options.providers.push(provider);
        options
    }
}
