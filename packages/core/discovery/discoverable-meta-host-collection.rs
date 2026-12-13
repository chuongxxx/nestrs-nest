use crate::{
    helpers::class_ref_registry::{classHierarchy, getClassRef},
    injector::{instance_wrapper::InstanceWrapper, modules_container::ModulesContainer},
};
use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock, RwLock},
};
static META_HOST_LINKS: LazyLock<RwLock<HashMap<TypeId, HashSet<String>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));
/// A query-local snapshot owns only the wrappers visible in that query.
/// Rebuilding from the current generation avoids a registry retaining dead modules.
pub type MetadataIndex = HashMap<String, indexmap::IndexMap<String, Arc<InstanceWrapper>>>;
pub struct DiscoverableMetaHostCollection;
impl DiscoverableMetaHostCollection {
    pub fn addClassMetaHostLink(target: TypeId, key: &str) {
        META_HOST_LINKS
            .write()
            .unwrap()
            .entry(target)
            .or_default()
            .insert(key.into());
    }
    pub fn getMetaKeysByInstanceWrapper(wrapper: &InstanceWrapper) -> HashSet<String> {
        // Compute class identity before acquiring the global index lock. It may
        // access a wrapper's instance lock; never nest those lock domains.
        if wrapper.isDetached() || wrapper.isAlias() {
            return HashSet::new();
        }
        let classes = Self::getClassRef(wrapper)
            .into_iter()
            .flat_map(classHierarchy)
            .collect::<Vec<_>>();
        let links = META_HOST_LINKS.read().unwrap();
        classes
            .into_iter()
            .filter_map(|id| links.get(&id))
            .flatten()
            .cloned()
            .collect()
    }
    pub(crate) fn getClassRef(wrapper: &InstanceWrapper) -> Option<TypeId> {
        if wrapper.isNotMetatype() {
            wrapper.instance().as_ref().map(getClassRef)
        } else {
            wrapper.class_ref()
        }
    }
    pub fn insertByMetaKey(key: &str, wrapper: Arc<InstanceWrapper>, index: &mut MetadataIndex) {
        let entries = index.entry(key.to_owned()).or_default();
        entries.shift_remove(wrapper.id());
        entries.insert(wrapper.id().to_owned(), wrapper);
    }
    pub fn removeInstanceWrappers(index: &mut MetadataIndex, wrappers: &[Arc<InstanceWrapper>]) {
        let ids: HashSet<_> = wrappers.iter().map(|w| w.id()).collect();
        index.retain(|_, entries| {
            entries.retain(|id, _| !ids.contains(id.as_str()));
            !entries.is_empty()
        });
    }
    fn inspectInstanceWrapper(wrapper: &Arc<InstanceWrapper>, index: &mut MetadataIndex) {
        for key in Self::getMetaKeysByInstanceWrapper(wrapper) {
            Self::insertByMetaKey(&key, wrapper.clone(), index);
        }
    }
    pub fn inspectProvider(wrapper: &Arc<InstanceWrapper>, index: &mut MetadataIndex) {
        if !wrapper.isAlias() {
            Self::inspectInstanceWrapper(wrapper, index);
        }
    }
    pub fn inspectController(wrapper: &Arc<InstanceWrapper>, index: &mut MetadataIndex) {
        Self::inspectInstanceWrapper(wrapper, index);
    }
    /// Compute live results from the container rather than keeping stale wrapper indexes.
    pub fn getProvidersByMetaKey(
        container: &ModulesContainer,
        key: &str,
    ) -> Vec<Arc<InstanceWrapper>> {
        Self::get_by_key(container, key, false)
    }
    pub fn getControllersByMetaKey(
        container: &ModulesContainer,
        key: &str,
    ) -> Vec<Arc<InstanceWrapper>> {
        Self::get_by_key(container, key, true)
    }
    fn get_by_key(
        container: &ModulesContainer,
        key: &str,
        controllers: bool,
    ) -> Vec<Arc<InstanceWrapper>> {
        let Ok(_graph) = container.tryGraphRead() else {
            return Vec::new();
        };
        let mut index = MetadataIndex::default();
        for module in container.values() {
            if controllers {
                for (_, wrapper) in module.controllers() {
                    Self::inspectController(&wrapper, &mut index);
                }
            } else {
                for (_, wrapper) in module.providers() {
                    Self::inspectProvider(&wrapper, &mut index);
                }
            }
        }
        index.remove(key).unwrap_or_default().into_values().collect()
    }
}
