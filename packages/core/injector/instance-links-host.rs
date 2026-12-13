use super::container::NestContainer;
use super::instance_wrapper::{InjectionToken, InstanceWrapper};
use super::module::{HostCollection, Module, WrapperCollection};
use super::modules_container::ModulesContainer;
use crate::errors::exceptions::unknown_element_exception::UnknownElementException;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct InstanceLink {
    pub token: InjectionToken,
    pub wrapperRef: Arc<InstanceWrapper>,
    pub collection: HostCollection,
    pub moduleId: String,
    owner: Arc<Module>,
}
impl InstanceLink {
    /// Read the live owner collection through a safe ordered snapshot.
    /// Registry mutation remains the responsibility of Module. The indexed
    /// wrapperRef is the wrapper at the time this host was constructed.
    pub fn collection_snapshot(&self) -> WrapperCollection {
        match self.collection {
            HostCollection::Providers => self.owner.providers(),
            HostCollection::Injectables => self.owner.injectables(),
            HostCollection::Controllers => self.owner.controllers(),
            HostCollection::Middlewares => self.owner.middlewares(),
        }
    }
    pub fn owner(&self) -> &Arc<Module> {
        &self.owner
    }
}
#[derive(Default)]
pub struct InstanceLinksHostOptions<'a> {
    pub moduleId: Option<&'a str>,
    pub each: bool,
}
pub enum InstanceLinks {
    One(InstanceLink),
    Each(Vec<InstanceLink>),
}
pub struct InstanceLinksHost {
    instanceLinks: HashMap<InjectionToken, Vec<InstanceLink>>,
}
impl InstanceLinksHost {
    pub fn new(container: &ModulesContainer) -> Self {
        let mut host = Self {
            instanceLinks: HashMap::new(),
        };
        host.initialize(container);
        host
    }
    /// Accept the native NestContainer as well as the module registry.
    pub fn from_container(container: &NestContainer) -> Self {
        Self::new(&container.getModules())
    }
    pub fn get(
        &self,
        token: &InjectionToken,
        options: InstanceLinksHostOptions<'_>,
    ) -> Result<InstanceLinks, UnknownElementException> {
        let not_found = || UnknownElementException::new(Some(&self.getInstanceNameByToken(token)));
        let links = self.instanceLinks.get(token).ok_or_else(not_found)?;
        if options.each {
            return Ok(InstanceLinks::Each(links.clone()));
        }
        let link = if let Some(moduleId) = options.moduleId.filter(|id| !id.is_empty()) {
            links.iter().find(|link| link.moduleId == moduleId)
        } else {
            links.last()
        };
        Ok(InstanceLinks::One(link.ok_or_else(not_found)?.clone()))
    }
    fn initialize(&mut self, container: &ModulesContainer) {
        for module in container.values() {
            let collections: [(HostCollection, WrapperCollection); 3] = [
                (HostCollection::Providers, module.providers()),
                (HostCollection::Injectables, module.injectables()),
                (HostCollection::Controllers, module.controllers()),
            ];
            for (collection, wrappers) in collections {
                for (token, wrapper) in wrappers {
                    self.addLink(wrapper, token, &module, collection);
                }
            }
        }
    }
    fn addLink(
        &mut self,
        wrapper: Arc<InstanceWrapper>,
        token: InjectionToken,
        moduleRef: &Arc<Module>,
        collectionName: HostCollection,
    ) {
        self.instanceLinks
            .entry(token.clone())
            .or_default()
            .push(InstanceLink {
                token,
                wrapperRef: wrapper,
                collection: collectionName,
                moduleId: moduleRef.id().into(),
                owner: moduleRef.clone(),
            });
    }
    fn getInstanceNameByToken(&self, token: &InjectionToken) -> String {
        match token {
            InjectionToken::String(name) => name.clone(),
            InjectionToken::Type(_) => token.reflectedName()
                .map(|name| crate::helpers::messages::shortClassName(name).to_owned())
                .or_else(|| self.instanceLinks.get(token)?.first().map(|link| link.wrapperRef.name.clone()))
                .unwrap_or_else(|| format!("{token:?}")),
            InjectionToken::Symbol(_) => format!("{token:?}"),
        }
    }
}
