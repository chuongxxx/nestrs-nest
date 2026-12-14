use crate::{Server, Transport};
use nest_core::{NestApplicationContext, injector::instance_wrapper::InjectionToken};
use std::{
    any::TypeId,
    collections::HashMap,
    sync::{LazyLock, RwLock},
};
type Binder = fn(&NestApplicationContext, &Server, Transport) -> Result<(), String>;
static LISTENERS: LazyLock<RwLock<HashMap<TypeId, Binder>>> = LazyLock::new(Default::default);
pub struct ListenerMetadataExplorer;
impl ListenerMetadataExplorer {
    #[doc(hidden)]
    pub fn define<T: 'static>(bind: Binder) {
        LISTENERS
            .write()
            .unwrap()
            .entry(TypeId::of::<T>())
            .or_insert(bind);
    }
    pub fn explore(
        app: &NestApplicationContext,
        server: &Server,
        transport: Transport,
    ) -> Result<(), String> {
        for (key, module) in app.container().getModules().entries() {
            for (token, wrapper) in module.controllers() {
                let InjectionToken::Type(id) = token else {
                    continue;
                };
                if wrapper.class_ref() != Some(id) {
                    continue;
                }
                let binder = LISTENERS.read().unwrap().get(&id).copied();
                if let Some(bind) = binder {
                    bind(&app.selectByKey(&key)?, server, transport)?;
                }
            }
        }
        Ok(())
    }
}
