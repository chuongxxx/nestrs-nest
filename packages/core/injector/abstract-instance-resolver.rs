use super::{
    container::NestContainer,
    injector::Injector,
    instance_links_host::{
        InstanceLink, InstanceLinks, InstanceLinksHost, InstanceLinksHostOptions,
    },
    instance_wrapper::{ContextId, InjectionToken, Instance, InstanceWrapper, Scope},
    module::Module,
};
use futures_util::future::join_all;
use std::sync::Arc;

#[derive(Clone)]
pub enum InstanceResult {
    One(Instance),
    Each(Vec<Instance>),
}
impl InstanceResult {
    pub fn one(self) -> Result<Instance, String> {
        match self {
            Self::One(v) => Ok(v),
            Self::Each(_) => Err("expected one instance".into()),
        }
    }
    pub fn each(self) -> Vec<Instance> {
        match self {
            Self::One(v) => vec![v],
            Self::Each(v) => v,
        }
    }
}
pub struct AbstractInstanceResolver {
    container: Arc<NestContainer>,
    injector: Injector,
}
impl AbstractInstanceResolver {
    pub fn new(container: Arc<NestContainer>) -> Self {
        Self {
            injector: Injector::new(container.clone()),
            container,
        }
    }
    /// A fresh, ordered index per lookup avoids retaining removed module and
    /// provider generations through a cached ModuleRef.
    fn instance_links_host(&self) -> InstanceLinksHost {
        InstanceLinksHost::new(&self.container.getModules())
    }
    pub(crate) fn ensure_module(&self, module: &Module) -> Result<(), String> {
        if self
            .container
            .getModuleByKey(&module.token())
            .is_some_and(|current| std::ptr::eq(current.as_ref(), module))
        {
            Ok(())
        } else {
            Err("instance module no longer exists".into())
        }
    }
    fn canonical(
        &self,
        link: &InstanceLink,
    ) -> Result<(Arc<Module>, Arc<InstanceWrapper>), String> {
        let owner = link.owner();
        self.ensure_module(owner)?;
        if link.wrapperRef.isDetached()
            || !owner
                .getWrapper(&link.token, link.collection)
                .is_some_and(|current| Arc::ptr_eq(&current, &link.wrapperRef))
        {
            return Err("instance provider was detached or replaced".into());
        }
        let (owner, wrapper) = self.injector.require_alias_target(owner, &link.wrapperRef)?;
        self.ensure_module(&owner)?;
        if wrapper.isDetached() {
            return Err("instance provider was detached".into());
        }
        Ok((owner, wrapper))
    }
    pub(crate) fn introspect(&self, token: &InjectionToken) -> Result<Scope, String> {
        let _graph = self.container.tryGraphRead()?;
        let InstanceLinks::One(link) = self
            .instance_links_host()
            .get(token, Default::default())
            .map_err(|e| e.to_string())?
        else {
            unreachable!()
        };
        let (owner, wrapper) = self.canonical(&link)?;
        self.injector.prepare(&owner, &wrapper)?;
        Ok(if !wrapper.isDependencyTreeStatic() {
            Scope::REQUEST
        } else {
            wrapper.scope()
        })
    }
    pub fn get(
        &self,
        token: &InjectionToken,
        module_id: Option<&str>,
        each: bool,
    ) -> Result<InstanceResult, String> {
        self.find(token, module_id, each)
    }
    pub fn find(
        &self,
        token: &InjectionToken,
        moduleId: Option<&str>,
        each: bool,
    ) -> Result<InstanceResult, String> {
        let _graph = self.container.tryGraphRead()?;
        let pluck = |link: InstanceLink| {
            let (owner, wrapper) = self.canonical(&link)?;
            self.injector.prepare(&owner, &wrapper)?;
            if wrapper.scope() != Scope::DEFAULT || !wrapper.isDependencyTreeStatic() {
                return Err(
                    crate::errors::exceptions::InvalidClassScopeException::new(Some(&wrapper.name))
                        .to_string(),
                );
            }
            // get() is synchronous, does not run a constructor or allocate a
            // missing host, and must not expose an incomplete deferred graph.
            self.injector.read_static_instance(&wrapper)
        };
        match self
            .instance_links_host()
            .get(token, InstanceLinksHostOptions { moduleId, each })
            .map_err(|e| e.to_string())?
        {
            InstanceLinks::One(link) => pluck(link).map(InstanceResult::One),
            InstanceLinks::Each(links) => links
                .into_iter()
                .map(pluck)
                .collect::<Result<Vec<_>, _>>()
                .map(InstanceResult::Each),
        }
    }
    pub async fn resolvePerContext(
        &self,
        token: &InjectionToken,
        contextModule: &Module,
        context: &ContextId,
        strict: bool,
        each: bool,
    ) -> Result<InstanceResult, String> {
        let _graph = self.container.tryGraphRead()?;
        self.ensure_module(contextModule)?;
        let pluck = |link: InstanceLink| async move {
            let (owner, wrapper) = self.canonical(&link)?;
            self.injector.prepare(&owner, &wrapper)?;
            // A static provider resolved through ModuleRef must not rerun
            // its request-scoped enhancers for each lookup.
            let value = if wrapper.isDependencyTreeStatic() && !wrapper.isTransient() {
                if self.container.contextOptions().preview && !owner.initOnPreview() {
                    self.injector.read_static_instance(&wrapper)?
                } else {
                    self.injector.load_prepared(&wrapper, &owner, &super::constants::STATIC_CONTEXT, None).await?
                }
            } else {
                self.injector.loadPerContext(&wrapper, &owner, context).await?
            };
            self.ensure_module(&owner)?;
            // Revalidate the original link as well (including alias removal).
            let (current_owner, current) = self.canonical(&link)?;
            if !Arc::ptr_eq(&current_owner, &owner) || !Arc::ptr_eq(&current, &wrapper) {
                return Err("instance provider was replaced during resolution".into());
            }
            Ok(value)
        };
        match self
            .instance_links_host()
            .get(
                token,
                InstanceLinksHostOptions {
                    moduleId: strict.then(|| contextModule.id()),
                    each,
                },
            )
            .map_err(|e| e.to_string())?
        {
            InstanceLinks::One(link) => pluck(link).await.map(InstanceResult::One),
            InstanceLinks::Each(links) => join_all(links.into_iter().map(pluck))
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map(InstanceResult::Each),
        }
    }
}
