use super::{ClientsModuleAsyncOptions, ClientsModuleOptions};
use crate::{Client, ClientProxyFactory};
use nest_core::{
    hooks::NativeLifecycle,
    interfaces::{AsyncModuleOptions, ModuleDefinition, ModuleMetadata, NativeProvider},
};
use std::sync::Arc;
#[derive(Default)]
pub struct ClientsModule;
impl ClientsModule {
    fn assignOnAppShutdownHook(provider: NativeProvider) -> NativeProvider {
        provider.with_lifecycle(NativeLifecycle {
            onApplicationShutdown: Some(Arc::new(|value, _| {
                Box::pin(async move {
                    let client = value
                        .downcast::<Client>()
                        .map_err(|_| "Incorrect client provider")?;
                    client.close().await.map_err(|error| error.to_string())
                })
            })),
            ..Default::default()
        })
    }
    pub fn register(options: impl Into<ClientsModuleOptions>) -> Result<ModuleDefinition, String> {
        let options = options.into();
        let mut metadata = ModuleMetadata::new::<Self>("ClientsModule");
        metadata.global = options.isGlobal;
        for entry in options.clients {
            let proxy = ClientProxyFactory::create(entry.options).map_err(|e| e.to_string())?;
            let provider =
                NativeProvider::value(entry.name.clone(), "ClientProxy", Arc::new(Client(proxy)));
            metadata
                .providers
                .push(Self::assignOnAppShutdownHook(provider));
            metadata.exports.push(entry.name);
        }
        Ok(ModuleDefinition::dynamic_module(metadata))
    }
    pub fn registerAsync(
        options: impl Into<ClientsModuleAsyncOptions>,
    ) -> Result<ModuleDefinition, String> {
        let options = options.into();
        let mut metadata = ModuleMetadata::new::<Self>("ClientsModule");
        for entry in options.clients {
            let factory = entry.options.useFactory;
            let config = AsyncModuleOptions::<Client> {
                imports: entry.options.imports,
                inject: entry.options.inject,
                providers: entry.options.providers,
                provideInjectionTokensFrom: entry.options.provideInjectionTokensFrom,
                useFactory: Arc::new(move |args| {
                    let pending = factory(args);
                    Box::pin(async move {
                        ClientProxyFactory::create(pending.await?)
                            .map(Client)
                            .map_err(|e| e.to_string())
                    })
                }),
            };
            let ModuleDefinition::Dynamic(next) =
                metadata.registerAsync(entry.name.clone(), config)
            else {
                return Err("Expected dynamic client module".into());
            };
            metadata = Arc::unwrap_or_clone(next);
            let provider = metadata
                .providers
                .iter_mut()
                .rev()
                .find(|p| p.registration.token == entry.name)
                .ok_or("Client provider missing")?;
            *provider = Self::assignOnAppShutdownHook(provider.clone());
            if !metadata.exports.contains(&entry.name) {
                metadata.exports.push(entry.name);
            }
            for extra in entry.extraProviders {
                metadata.exports.push(extra.registration.token.clone());
                metadata.providers.push(extra);
            }
        }
        metadata.global = options.isGlobal;
        Ok(ModuleDefinition::dynamic_module(metadata))
    }
}
