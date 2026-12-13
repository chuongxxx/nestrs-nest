use crate::{Gateway, GatewayReply, WsException, WsResponse};
use nest_core::{NestApplicationContext, injector::instance_wrapper::InjectionToken};
use std::{
    any::TypeId,
    collections::HashMap,
    sync::{LazyLock, RwLock},
};

type Factory = fn(&NestApplicationContext) -> Result<Gateway, String>;
// Only static type descriptors live here. Resolve providers in the owning module.
static FACTORIES: LazyLock<RwLock<HashMap<TypeId, Factory>>> = LazyLock::new(Default::default);
pub struct GatewayMetadataExplorer;
impl GatewayMetadataExplorer {
    #[doc(hidden)]
    pub fn define<T: 'static>(factory: Factory) {
        FACTORIES
            .write()
            .unwrap()
            .entry(TypeId::of::<T>())
            .or_insert(factory);
    }
    pub fn explore(app: &NestApplicationContext) -> Result<Vec<Gateway>, String> {
        let mut gateways = Vec::new();
        for (key, module) in app.container().getModules().entries() {
            for (token, wrapper) in module.providers() {
                let InjectionToken::Type(id) = token else {
                    continue;
                };
                if wrapper.class_ref() != Some(id) {
                    continue;
                }
                let factory = FACTORIES.read().unwrap().get(&id).copied();
                if let Some(factory) = factory {
                    gateways.push(factory(&app.selectByKey(&key)?)?);
                }
            }
        }
        Ok(gateways)
    }
}
pub trait IntoGatewayReply {
    fn into_reply(self) -> Result<GatewayReply, WsException>;
}
impl IntoGatewayReply for GatewayReply {
    fn into_reply(self) -> Result<GatewayReply, WsException> {
        Ok(self)
    }
}
impl IntoGatewayReply for WsResponse {
    fn into_reply(self) -> Result<GatewayReply, WsException> {
        Ok(GatewayReply::Event(self))
    }
}
impl IntoGatewayReply for serde_json::Value {
    fn into_reply(self) -> Result<GatewayReply, WsException> {
        Ok(GatewayReply::Value(self))
    }
}
impl IntoGatewayReply for () {
    fn into_reply(self) -> Result<GatewayReply, WsException> {
        Ok(GatewayReply::None)
    }
}
impl<T: IntoGatewayReply> IntoGatewayReply for Result<T, WsException> {
    fn into_reply(self) -> Result<GatewayReply, WsException> {
        self?.into_reply()
    }
}
