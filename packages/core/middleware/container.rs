use super::builder::{MiddlewareConfiguration, MiddlewareEntry};
use crate::injector::instance_wrapper::{InjectionToken, InstanceWrapper, InstanceWrapperMetadata};
use std::collections::HashMap;
pub type MiddlewareCollection = indexmap::IndexMap<InjectionToken, Arc<InstanceWrapper>>;

fn wrappers(host: &str, configs: &[MiddlewareConfiguration]) -> MiddlewareCollection {
    let mut out = MiddlewareCollection::new();
    for item in configs.iter().flat_map(|c| &c.middleware) {
        if let MiddlewareEntry::Provider {
            module,
            token,
            wrapper,
            ..
        } = item.unbound()
        {
            if let Some(w) = wrapper.clone().or_else(|| module.middlewareProvider(token)) {
                out.insert(token.clone(), w);
            }
            continue;
        }
        let name = match item {
            MiddlewareEntry::Bound { name, .. } => name.clone(),
            _ => super::utils::assignToken(None),
        };
        let token = InjectionToken::named(&name);
        let mut meta = InstanceWrapperMetadata::new(token.clone(), name);
        meta.hostName = host.into();
        meta.instance.instance = Some(Arc::new(item.clone()));
        meta.instance.isResolved = true;
        meta.instance.isConstructorCalled = true;
        out.insert(token, InstanceWrapper::new(meta));
    }
    out
}
use std::sync::{Arc, RwLock};
pub type ModuleConfigurations = Vec<(String, Arc<[MiddlewareConfiguration]>)>;
#[derive(Default)]
struct State {
    views: HashMap<String, (std::sync::Weak<crate::injector::module::Module>, Arc<MiddlewareCollection>)>,
    manual_wrappers: HashMap<String, MiddlewareCollection>,
    generated_wrappers: HashMap<String, MiddlewareCollection>,
    manual: ModuleConfigurations,
    generated: ModuleConfigurations,
    module_order: std::collections::HashMap<String, usize>,
    published: std::sync::OnceLock<Arc<[MiddlewareConfiguration]>>,
}
impl State {
    fn merged(&self, key: &str) -> MiddlewareCollection {
        let mut wrappers = self.manual_wrappers.get(key).cloned().unwrap_or_default();
        if let Some(generated) = self.generated_wrappers.get(key) {
            wrappers.extend(generated.clone());
        }
        wrappers
    }
    fn bind(&mut self, key: &str, module: &Arc<crate::injector::module::Module>) -> Option<Arc<MiddlewareCollection>> {
        let view = Arc::new(self.merged(key));
        module.bindMiddlewareView(&view);
        self.views.insert(key.to_owned(), (Arc::downgrade(module), view)).map(|(_, old)| old)
    }

    fn ordered(&self) -> ModuleConfigurations {
        if self.manual.is_empty() {
            return self.generated.clone();
        }
        let mut merged = self.manual.clone();
        for (key, entries) in &self.generated {
            if let Some((_, existing)) = merged.iter_mut().find(|(k, _)| k == key) {
                *existing = existing.iter().chain(entries.iter()).cloned().collect();
            } else {
                merged.push((key.clone(), entries.clone()));
            }
        }
        // Unscoped manual registrations remain before module-bound middleware.
        merged.sort_by_key(|(key, _)| self.module_order.get(key).copied());
        merged
    }
}
#[derive(Default, Clone)]
pub struct MiddlewareContainer {
    owner: std::sync::Weak<crate::injector::container::NestContainer>,
    configurations: Arc<RwLock<State>>,
}

/// A live ordered registry. Each iteration gets one consistent snapshot and
/// releases the read lock before running user code.
#[derive(Clone)]
pub struct ConfigurationMap(MiddlewareContainer);
impl ConfigurationMap {
    pub fn snapshot(&self) -> ModuleConfigurations {
        self.0.configurations.read().unwrap().ordered()
    }
    pub fn len(&self) -> usize {
        self.snapshot().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn get(&self, key: &str) -> Option<Arc<[MiddlewareConfiguration]>> {
        self.snapshot()
            .into_iter()
            .find(|(name, _)| name == key)
            .map(|(_, v)| v)
    }
    pub fn insert(&self, key: impl Into<String>, config: MiddlewareConfiguration) {
        self.0.insertConfig(vec![config], key);
    }
}
impl IntoIterator for ConfigurationMap {
    type Item = (String, Arc<[MiddlewareConfiguration]>);
    type IntoIter = std::vec::IntoIter<Self::Item>;
    fn into_iter(self) -> Self::IntoIter {
        self.snapshot().into_iter()
    }
}
impl MiddlewareContainer {
    pub fn new(container: &Arc<crate::injector::container::NestContainer>) -> Self {
        Self {
            owner: Arc::downgrade(container),
            ..Default::default()
        }
    }
    pub(super) fn module(&self, key: &str) -> Option<Arc<crate::injector::module::Module>> {
        self.owner.upgrade()?.getModuleByKey(key)
    }
    pub fn addConfig(&self, config: Vec<MiddlewareConfiguration>, moduleKey: impl Into<String>) {
        self.insertConfig(config, moduleKey);
    }
    pub fn reserveConfig(&self, moduleKey: impl Into<String>) {
        let mut state = self.configurations.write().unwrap();
        Self::getTargetConfig(&mut state.manual, moduleKey.into());
    }
    fn getTargetConfig(
        configs: &mut ModuleConfigurations,
        key: String,
    ) -> &mut Arc<[MiddlewareConfiguration]> {
        let index = configs
            .iter()
            .position(|(name, _)| name == &key)
            .unwrap_or_else(|| {
                configs.push((key, Arc::from([])));
                configs.len() - 1
            });
        &mut configs[index].1
    }
    pub fn insertConfig(&self, config: Vec<MiddlewareConfiguration>, moduleKey: impl Into<String>) {
        let key = moduleKey.into();
        let owner = self.module(&key);
        let incoming: Vec<_> = config
            .iter()
            .map(|c| wrappers(&key, std::slice::from_ref(c)))
            .collect();
        let mut state = self.configurations.write().unwrap();
        let target = Self::getTargetConfig(&mut state.manual, key.clone());
        let mut seen: std::collections::HashSet<_> = target
            .iter()
            .map(MiddlewareConfiguration::identity)
            .collect();
        let mut combined = target.to_vec();
        let mut added = vec![];
        for (entry, collection) in config.iter().zip(&incoming) {
            if seen.insert(entry.identity()) {
                combined.push(entry.clone());
                added.push(collection);
            }
        }
        if added.is_empty() {
            return;
        }
        *target = combined.into();
        let collection = state.manual_wrappers.entry(key.clone()).or_default();
        let retired: Vec<_> = added
            .into_iter()
            .flat_map(|map| map.iter())
            .filter_map(|(k, w)| collection.insert(k.clone(), w.clone()))
            .collect();
        let previous = owner.as_ref().and_then(|module| state.bind(&key, module));
        let old = state.published.take();
        drop(state);
        drop((old, retired, previous));
    }
    pub fn getConfigs(&self) -> Vec<MiddlewareConfiguration> {
        self.snapshot().to_vec()
    }
    pub(crate) fn snapshot(&self) -> Arc<[MiddlewareConfiguration]> {
        let state = self.configurations.read().unwrap();
        state
            .published
            .get_or_init(|| {
                state
                    .ordered()
                    .into_iter()
                    .flat_map(|(_, entries)| entries.to_vec())
                    .collect()
            })
            .clone()
    }
    pub fn getConfigurations(&self) -> ConfigurationMap {
        ConfigurationMap(self.clone())
    }
    pub fn replaceGeneratedConfigurations(&self, config: ModuleConfigurations) {
        self.publish(config, Default::default());
    }
    pub(crate) fn publish(
        &self,
        config: ModuleConfigurations,
        order: std::collections::HashMap<String, usize>,
    ) {
        // Resolve modules before taking the publication lock to avoid lock inversion.
        let owners: Vec<_> = config.iter().filter_map(|(key, _)| {
            self.module(key).map(|module| (key.clone(), module))
        }).collect();
        let generated = config
            .iter()
            .map(|(key, entries)| (key.clone(), wrappers(key, entries)))
            .collect();
        let mut state = self.configurations.write().unwrap();
        let retired = std::mem::replace(&mut state.generated_wrappers, generated);
        let mut old_views: Vec<Arc<MiddlewareCollection>> = Vec::new();
        // A removed generated group may still have manual entries. Rebind the same
        // module when this happens, and retire obsolete views after releasing the lock.
        for (key, module) in &owners {
            old_views.extend(state.bind(key, module));
        }
        let mut retained = Vec::new();
        for key in retired.keys() {
            if state.generated_wrappers.contains_key(key) {
                continue;
            }
            if let Some((owner, view)) = state.views.remove(key) {
                if let Some(module) = owner.upgrade() {
                    if state.manual_wrappers.contains_key(key) {
                        state.bind(key, &module);
                    } else {
                        module.clearMiddlewareView(&view);
                    }
                    retained.push(module);
                }
                old_views.push(view);
            }
        }
        let previous = std::mem::replace(&mut state.generated, config);
        state.module_order = order;
        let old = state.published.take();
        drop(state);
        // Middleware closures can own values whose destructors re-enter the container.
        drop((previous, old, retired, old_views, owners, retained));
    }
    /// The ordered map is a read snapshot. Its wrappers retain their identity
    /// until the corresponding registration is replaced.
    pub fn getMiddlewareCollection(&self, key: &str) -> MiddlewareCollection {
        let mut result: MiddlewareCollection = self
            .module(key)
            .map(|module| module.localMiddlewares().into_iter().collect())
            .unwrap_or_default();
        let state = self.configurations.read().unwrap();
        result.extend(state.merged(key));
        result
    }
    pub fn getMiddlewareWrappers(
        &self,
        key: &str,
    ) -> HashMap<InjectionToken, Arc<InstanceWrapper>> {
        self.getMiddlewareCollection(key).into_iter().collect()
    }
    pub fn getMiddlewareConfigurations(
        &self,
        moduleKey: &str,
    ) -> Option<Arc<[MiddlewareConfiguration]>> {
        self.getConfigurations()
            .into_iter()
            .find(|(key, _)| key == moduleKey)
            .map(|(_, cfg)| cfg)
    }
}
