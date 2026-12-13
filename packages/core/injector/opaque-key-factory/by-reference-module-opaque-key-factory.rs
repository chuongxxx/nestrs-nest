use super::interfaces::module_opaque_key_factory_interface::ModuleOpaqueKeyFactory;
use crate::injector::instance_wrapper::InjectionToken;
use crate::inspector::uuid_factory::UuidFactory;
use crate::interfaces::module_definition_interface::ModuleMetadata;
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Clone, Copy, Default)]
pub enum KeyGenerationStrategy {
    #[default]
    Random,
    Shallow,
}
#[derive(Clone, Hash, PartialEq, Eq)]
enum Key {
    Static(InjectionToken),
    Dynamic(u64),
}
pub struct ByReferenceModuleOpaqueKeyFactory {
    strategy: KeyGenerationStrategy,
    ids: Mutex<HashMap<Key, String>>,
}
impl ByReferenceModuleOpaqueKeyFactory {
    pub fn new(strategy: KeyGenerationStrategy) -> Self {
        Self {
            strategy,
            ids: Mutex::new(HashMap::new()),
        }
    }
    fn getOrCreateModuleId(&self, module: &ModuleMetadata, dynamic: bool) -> String {
        let key = if dynamic {
            Key::Dynamic(module.dynamicIdentity)
        } else {
            Key::Static(module.module.registration.token.clone())
        };
        self.ids
            .lock()
            .unwrap()
            .entry(key)
            .or_insert_with(|| {
                let id = self.generateRandomString();
                if matches!(self.strategy, KeyGenerationStrategy::Shallow) {
                    let value = if dynamic {
                        format!(
                            "dynamic:{:?}:{}:{}:{}",
                            module.module.registration.token,
                            module.module.registration.name.len(),
                            module.module.registration.name,
                            super::deep_hashed_module_opaque_key_factory::DeepHashedModuleOpaqueKeyFactory::stringify(module).unwrap_or_default()
                        )
                    } else {
                        format!(
                            "static:{:?}:{}",
                            module.module.registration.token, module.module.registration.name
                        )
                    };
                    format!("{id}:{}", Self::hashString(&value))
                } else {
                    id
                }
            })
            .clone()
    }
    fn hashString(value: &str) -> String {
        super::deep_hashed_module_opaque_key_factory::sha256(value.as_bytes())
    }
    fn generateRandomString(&self) -> String {
        UuidFactory::random_id()
    }
}
impl Default for ByReferenceModuleOpaqueKeyFactory {
    fn default() -> Self {
        Self::new(KeyGenerationStrategy::Random)
    }
}
impl ModuleOpaqueKeyFactory for ByReferenceModuleOpaqueKeyFactory {
    fn createForStatic(&self, module: &ModuleMetadata) -> String {
        self.getOrCreateModuleId(module, false)
    }
    fn createForDynamic(&self, module: &ModuleMetadata) -> String {
        self.getOrCreateModuleId(module, true)
    }
}
