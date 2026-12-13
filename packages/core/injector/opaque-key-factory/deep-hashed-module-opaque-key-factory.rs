use super::interfaces::module_opaque_key_factory_interface::ModuleOpaqueKeyFactory;
use crate::injector::instance_wrapper::InjectionToken;
use crate::inspector::uuid_factory::UuidFactory;
use crate::interfaces::module_definition_interface::ModuleMetadata;
use std::collections::HashMap;
use std::sync::Mutex;

/// Typed option data for dynamic modules. Function source must be supplied
/// by the declaring module because a Rust closure may capture opaque state.
pub enum OpaqueValue {
    Json(serde_json::Value),
    Class(&'static str),
    Function(String),
    Symbol(String),
    BigInt(i128),
    UnsignedBigInt(u128),
    Map(Vec<(OpaqueValue, OpaqueValue)>),
    Set(Vec<OpaqueValue>),
    RegExp(String),
    Array(Vec<OpaqueValue>),
    Object(Vec<(String, OpaqueValue)>),
}
impl OpaqueValue {
    pub fn class<T>() -> Self { Self::Class(std::any::type_name::<T>()) }
}
impl ModuleMetadata {
    /// Supply the complete configuration, including captured factory options.
    /// Unsupported values without canonical options retain reference identity.
    pub fn withDynamicOptions(mut self, options: OpaqueValue) -> Self {
        self.dynamicFingerprint = Some(DeepHashedModuleOpaqueKeyFactory::replacer(options).to_string());
        self
    }
}

#[derive(Default)]
pub struct DeepHashedModuleOpaqueKeyFactory {
    moduleIdsCache: Mutex<HashMap<InjectionToken, String>>,
    moduleTokenCache: Mutex<HashMap<String, String>>,
}
impl DeepHashedModuleOpaqueKeyFactory {
    pub fn replacer(value: OpaqueValue) -> serde_json::Value {
        use serde_json::{Value, json};
        match value {
            OpaqueValue::Json(value) => value,
            OpaqueValue::Class(name) => Value::String(name.to_owned()),
            OpaqueValue::Function(source) => Value::String(source),
            OpaqueValue::Symbol(name) => Value::String(format!("Symbol({name})")),
            OpaqueValue::BigInt(value) => json!({"BigInt": value.to_string()}),
            OpaqueValue::UnsignedBigInt(value) => json!({"BigInt": value.to_string()}),
            OpaqueValue::RegExp(pattern) => json!({"RegExp": pattern}),
            OpaqueValue::Map(entries) => {
                let entries = entries.into_iter().map(|(key, value)| {
                    Value::Array(vec![Self::replacer(key), Self::replacer(value)])
                }).collect::<Vec<_>>();
                json!({"Map": entries})
            }
            OpaqueValue::Set(values) => json!({"Set": Self::replacer(OpaqueValue::Array(values))}),
            OpaqueValue::Array(values) => Value::Array(values.into_iter().map(Self::replacer).collect()),
            OpaqueValue::Object(entries) => Value::Object(entries.into_iter()
                .map(|(key, value)| (key, Self::replacer(value))).collect()),
        }
    }
    pub fn new() -> Self {
        Self::default()
    }
    pub fn getModuleId(&self, module: &ModuleMetadata) -> String {
        self.moduleIdsCache
            .lock()
            .unwrap()
            .entry(module.module.registration.token.clone())
            .or_insert_with(UuidFactory::random_id)
            .clone()
    }
    pub fn getModuleName<'a>(&self, module: &'a ModuleMetadata) -> &'a str {
        &module.module.registration.name
    }
    pub fn getStringifiedOpaqueToken(&self, module: &ModuleMetadata) -> Option<String> {
        // Keep explicit fingerprints byte-exact, including empty strings.
        let dynamic = Self::stringify(module)?;
        Some(format!(r#"{{"id":{},"module":{},"dynamic":{}}}"#,
            serde_json::to_string(&self.getModuleId(module)).ok()?,
            serde_json::to_string(self.getModuleName(module)).ok()?, dynamic))
    }

    /// Unknown captures must not silently collapse into the same JSON value.
    /// A forward reference is never executed merely to compute a key.
    pub(super) fn stringify(module: &ModuleMetadata) -> Option<String> {
        use crate::injector::instance_wrapper::{Instance, Provider};
        use crate::interfaces::module_definition_interface::ModuleDefinition;
        use serde_json::{Value, json};
        fn value_of(value: &Instance) -> Option<Value> {
            macro_rules! scalar {
                ($($ty:ty),*) => { $(
                    if let Some(v) = value.downcast_ref::<$ty>() {
                        return Some(json!([stringify!($ty), v]));
                    }
                )* };
            }
            scalar!(String, &'static str, bool, u8, u16, u32, u64, usize, i8, i16, i32, i64, isize, Value);
            if let Some(v) = value.downcast_ref::<u128>() {
                return Some(json!({"BigInt":v.to_string()}));
            }
            if let Some(v) = value.downcast_ref::<i128>() {
                return Some(json!({"BigInt":v.to_string()}));
            }
            None
        }
        if let Some(fp) = &module.dynamicFingerprint {
            return serde_json::to_string(&json!({"fingerprint":fp})).ok();
        }
        if !module.controllers.is_empty() || module.middlewareConfigurer.is_some()
            || module.asyncMiddlewareConfigurer.is_some() {
            return None;
        }
        let mut imports = Vec::new();
        for definition in &module.imports {
            match definition {
                ModuleDefinition::Static(m) => imports.push(format!("{:?}", m.module.registration.token)),
                ModuleDefinition::Dynamic(m) => imports.push(format!("dynamic:{}", m.dynamicIdentity)),
                ModuleDefinition::Forward(_) => return None,
            }
        }
        let mut providers = Vec::new();
        for provider in &module.providers {
            if provider.constructor.is_some() || !provider.metadata.is_empty()
                || provider.enhancer_adapter.is_some() || !provider.enhancer_references.is_empty() {
                return None;
            }
            let reg = &provider.registration;
            let payload = match &reg.provider {
                Provider::Value(v) => json!({"useValue":value_of(v)?}),
                Provider::Existing(token) => json!({"useExisting":format!("{token:?}")}),
                _ => return None,
            };
            providers.push(json!([format!("{:?}", reg.token), reg.name, reg.entry,
                format!("{:?}",reg.scope), reg.durable, payload]));
        }
        serde_json::to_string(&json!({
            "global":module.global, "path":module.modulePath, "imports":imports,
            "providers":providers, "exports":format!("{:?}", module.exports)
        })).ok()
    }
    fn getUnserializableModuleId(&self, module: &ModuleMetadata) -> String {
        // The definition already carries a process-unique reference identity.
        // No per-dynamic-definition cache is needed.
        module.dynamicIdentity.to_string()
    }
    fn hashString(value: &str) -> String {
        sha256(value.as_bytes())
    }
}
impl ModuleOpaqueKeyFactory for DeepHashedModuleOpaqueKeyFactory {
    fn createForStatic(&self, module: &ModuleMetadata) -> String {
        let key = format!(
            "{}_{}",
            self.getModuleId(module),
            self.getModuleName(module)
        );
        self.moduleTokenCache
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_insert_with(|| Self::hashString(&key))
            .clone()
    }
    fn createForDynamic(&self, module: &ModuleMetadata) -> String {
        let start = std::time::Instant::now();
        let serialized = self.getStringifiedOpaqueToken(module);
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        if ms > 10.0 {
            eprintln!("The module \"{}\" is taking {ms:.2}ms to serialize, this may be caused by larger objects statically assigned to the module. Consider changing the \"moduleIdGeneratorAlgorithm\" option to \"reference\" to improve the performance.", self.getModuleName(module));
        }
        let value = serialized.unwrap_or_else(|| {
            format!(
                "reference:{}:{}:{}:{}",
                self.getModuleId(module),
                self.getModuleName(module).len(),
                self.getModuleName(module),
                self.getUnserializableModuleId(module)
            )
        });
        Self::hashString(&value)
    }
}
pub(crate) fn sha256(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    format!("{:x}", Sha256::digest(data))
}
