use crate::ClientOptions;
use nest_core::{
    injector::instance_wrapper::InjectionToken,
    interfaces::{AsyncModuleOptions, NativeProvider},
};
pub struct ClientsProvider {
    pub name: InjectionToken,
    pub options: ClientOptions,
}
impl ClientsProvider {
    pub fn new(name: impl Into<InjectionToken>, options: ClientOptions) -> Self {
        Self {
            name: name.into(),
            options,
        }
    }
}
pub struct ClientsProviderAsyncOptions {
    pub name: InjectionToken,
    pub options: AsyncModuleOptions<ClientOptions>,
    pub extraProviders: Vec<NativeProvider>,
}
impl ClientsProviderAsyncOptions {
    pub fn new(
        name: impl Into<InjectionToken>,
        options: AsyncModuleOptions<ClientOptions>,
    ) -> Self {
        Self {
            name: name.into(),
            options,
            extraProviders: vec![],
        }
    }
}
pub struct ClientsOptions<T> {
    pub clients: Vec<T>,
    pub isGlobal: bool,
}
impl<T> From<Vec<T>> for ClientsOptions<T> {
    fn from(clients: Vec<T>) -> Self {
        Self {
            clients,
            isGlobal: false,
        }
    }
}
pub type ClientsModuleOptions = ClientsOptions<ClientsProvider>;
pub type ClientsModuleAsyncOptions = ClientsOptions<ClientsProviderAsyncOptions>;
