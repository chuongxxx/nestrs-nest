use super::{
    abstract_instance_resolver::{AbstractInstanceResolver, InstanceResult},
    constants::STATIC_CONTEXT,
    container::{GraphReadGuard, NestContainer},
    injector::Injector,
    instance_wrapper::*,
    module::{HostCollection, Module},
};
use crate::interfaces::module_definition_interface::NativeProvider;
pub use nest_common::interfaces::GetOrResolveOptions as ModuleRefGetOrResolveOpts;
use std::sync::{Arc, Weak};
// The temporary wrapper must detach even when its creation future is dropped.
struct TemporaryWrapper(Arc<InstanceWrapper>);
impl Drop for TemporaryWrapper {
    fn drop(&mut self) {
        self.0.detachFromDependencies();
    }
}
#[derive(Clone)]
pub struct ModuleRef {
    container: Weak<NestContainer>,
    module: Weak<Module>,
}
impl ModuleRef {
    pub(crate) fn middlewareWrapper(&self, provider: &NativeProvider) -> Result<Arc<InstanceWrapper>, String> {
        let (_, module, _graph) = self.upgrade()?;
        // The middleware snapshot owns this wrapper. Never mutate the provider
        // graph under a read guard or replace an in-flight request's wrapper.
        let wrapper = module.createTemporaryWrapper(&provider.registration);
        if let Some(ctor) = provider.constructor.clone() {
            wrapper.set_native_constructor(ctor);
        }
        Ok(wrapper)
    }
    pub(crate) async fn resolveMiddleware(&self, wrapper: &Arc<InstanceWrapper>, context: &ContextId) -> Result<Instance, String> {
        let (container, module, _graph) = self.upgrade()?;
        Injector::new(container).loadPerContext(wrapper, &module, context).await
    }
    pub(crate) fn middlewareProvider(&self, token: &InjectionToken) -> Option<Arc<InstanceWrapper>> {
        self.module.upgrade()?.getProviderByKey(token)
    }
    pub(crate) fn middlewareContainer(&self) -> Option<Arc<NestContainer>> {
        self.container.upgrade()
    }
    pub(crate) fn sameModule(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.module, &other.module)
    }
    pub(crate) fn middlewareMetadata(&self, token: &InjectionToken)
        -> (Vec<String>, Vec<nest_common::NativeMetadataEntry>)
    {
        let Some(container) = self.container.upgrade() else { return Default::default() };
        let Some(module) = self.module.upgrade() else { return Default::default() };
        let Some(metadata) = container.metadata(&module.token()) else { return Default::default() };
        let Some(provider) = metadata.providers.iter().rev()
            .find(|provider| &provider.registration.token == token) else { return Default::default() };
        Self::middlewareProviderMetadata(provider)
    }
    pub(crate) fn middlewareProviderMetadata(provider: &NativeProvider)
        -> (Vec<String>, Vec<nest_common::NativeMetadataEntry>)
    {
        let mut names = Vec::new();
        for binding in &provider.enhancer_references {
            if binding.subtype == crate::constants::EnhancerSubtype::Filter
                && binding.token.is_some() && binding.parameter.is_none()
                && matches!(binding.method.as_deref(), None | Some("use" | "r#use"))
                && !names.contains(&binding.name)
            {
                names.push(binding.name.clone());
            }
        }
        (names, crate::middleware::utils::copyMetadata(&provider.metadata))
    }
    pub fn new(container: &Arc<NestContainer>, module: &Arc<Module>) -> Self {
        Self {
            container: Arc::downgrade(container),
            module: Arc::downgrade(module),
        }
    }
    fn upgrade(&self) -> Result<(Arc<NestContainer>, Arc<Module>, GraphReadGuard), String> {
        let container = self.container.upgrade().ok_or("container dropped")?;
        let graph = container.tryGraphRead()?;
        let module = self.module.upgrade().ok_or("module dropped")?;
        if !container
            .getModuleByKey(&module.token())
            .is_some_and(|current| Arc::ptr_eq(&module, &current))
        {
            return Err("module was removed or replaced".into());
        }
        Ok((container, module, graph))
    }
    pub fn get(
        &self,
        token: &InjectionToken,
        options: ModuleRefGetOrResolveOpts,
    ) -> Result<InstanceResult, String> {
        let (container, module, _graph) = self.upgrade()?;
        AbstractInstanceResolver::new(container).get(
            token,
            options.strict.then(|| module.id()),
            options.each,
        )
    }
    /// Resolve an optional singleton using constructor injection visibility (including re-exports).
    pub fn getVisibleProvider(&self, token: &InjectionToken) -> Result<Option<Instance>, String> {
        let (container, module, _graph) = self.upgrade()?;
        let Some((owner, _)) = Injector::new(container.clone()).tryLookupComponent(&module, token)? else {
            return Ok(None);
        };
        AbstractInstanceResolver::new(container).get(token, Some(owner.id()), false)?.one().map(Some)
    }
    pub async fn resolve(
        &self,
        token: &InjectionToken,
        context: Option<ContextId>,
        options: ModuleRefGetOrResolveOpts,
    ) -> Result<InstanceResult, String> {
        let (container, module, _graph) = self.upgrade()?;
        AbstractInstanceResolver::new(container)
            .resolvePerContext(
                token,
                &module,
                &context.unwrap_or_default(),
                options.strict,
                options.each,
            )
            .await
    }
    /// Resolve the exact controller in its declaring module, not a provider alias or a
    /// same-type controller registered in a different module.
    pub async fn resolveController(
        &self,
        token: &InjectionToken,
        context: &ContextId,
    ) -> Result<Instance, String> {
        let (container, module, _graph) = self.upgrade()?;
        let wrapper = module
            .getWrapper(token, HostCollection::Controllers)
            .ok_or_else(|| format!("controller not registered: {token:?}"))?;
        Injector::new(container)
            .loadPerContext(&wrapper, &module, context)
            .await
    }
    pub async fn resolveEnhancer(
        &self,
        token: &InjectionToken,
        host: &InjectionToken,
        context: &ContextId,
    ) -> Result<Instance, String> {
        let (container, module, _graph) = self.upgrade()?;
        let wrapper = module
            .getWrapper(token, HostCollection::Injectables)
            .ok_or_else(|| format!("enhancer not registered: {token:?}"))?;
        let inquirer = module
            .getWrapper(host, HostCollection::Controllers)
            .or_else(|| module.getProviderByKey(host))
            .ok_or("enhancer host missing")?;
        let injector = Injector::new(container);
        injector.prepare(&module, &wrapper)?;
        injector
            .loadInstance(&wrapper, &module, context, Some(inquirer))
            .await
    }
    /// Read a previously resolved application enhancer. The root inquirer
    /// is the canonical provider itself, as in resolvePerContext.
    pub(crate) fn getInitializedProvider(
        &self,
        token: &InjectionToken,
        context: &ContextId,
    ) -> Result<Option<Instance>, String> {
        let (container, module, _graph) = self.upgrade()?;
        let wrapper = module
            .getProviderByKey(token)
            .or_else(|| module.getWrapper(token, HostCollection::Injectables))
            .ok_or("application enhancer missing")?;
        Injector::new(container).read_initialized_instance(&module, &wrapper, context, None)
    }
    /// Observe a local enhancer without invoking its factory on an error path.
    pub(crate) fn getInitializedEnhancer(
        &self,
        token: &InjectionToken,
        host: &InjectionToken,
        context: &ContextId,
    ) -> Result<Option<Instance>, String> {
        let (container, module, _graph) = self.upgrade()?;
        let wrapper = module
            .getWrapper(token, HostCollection::Injectables)
            .ok_or("enhancer not registered")?;
        let inquirer = module
            .getWrapper(host, HostCollection::Controllers)
            .or_else(|| module.getProviderByKey(host))
            .ok_or("enhancer host missing")?;
        Injector::new(container).read_initialized_instance(
            &module,
            &wrapper,
            context,
            Some(&inquirer),
        )
    }
    pub async fn create(
        &self,
        provider: NativeProvider,
        context: Option<ContextId>,
    ) -> Result<Instance, String> {
        if !matches!(
            &provider.registration.provider,
            Provider::Class {
                metatype: Metatype::Class { .. },
                ..
            }
        ) {
            return Err(crate::errors::exceptions::InvalidClassException::new(
                &provider.registration.name,
            )
            .to_string());
        }
        self.instantiateClass(provider, context).await
    }
    pub fn introspect(&self, token: &InjectionToken) -> Result<Scope, String> {
        let (container, _, _graph) = self.upgrade()?;
        AbstractInstanceResolver::new(container).introspect(token)
    }
    pub fn registerRequestByContextId(
        &self,
        request: Instance,
        context: &ContextId,
    ) -> Result<(), String> {
        let (container, _, _graph) = self.upgrade()?;
        container.registerRequestProvider(request, context)
    }
    async fn instantiateClass(
        &self,
        provider: NativeProvider,
        context: Option<ContextId>,
    ) -> Result<Instance, String> {
        let (container, module, _graph) = self.upgrade()?;
        // Construct a detached-from-registry wrapper using the selected module
        // as its host. Repeated calls must never share transient cache identity.
        let mut registration = provider.registration;
        // Upstream instantiateClass constructs a fresh root directly. Its own
        // REQUEST annotation does not require a context if all dependencies
        // are static. Only this unregistered, temporary wrapper is normalized.
        // Actual registered providers keep their declared scope.
        let static_context = context
            .as_ref()
            .is_none_or(|context| *context == *STATIC_CONTEXT);
        if static_context
            && registration.scope == Scope::REQUEST
            && let Provider::Class { scope, durable, .. } = &mut registration.provider
        {
            registration.scope = Scope::DEFAULT;
            registration.durable = None;
            *scope = Scope::DEFAULT;
            *durable = None;
        }
        let wrapper = module.createTemporaryWrapper(&registration);
        if let Some(ctor) = provider.constructor {
            wrapper.set_native_constructor(ctor);
        }
        let temporary_wrapper = TemporaryWrapper(wrapper);
        let wrapper = &temporary_wrapper.0;
        let injector = Injector::new(container);
        injector.prepare(&module, wrapper)?;
        if static_context && !wrapper.isDependencyTreeStatic() {
            return Err(
                crate::errors::exceptions::RequestScopedCreateException::new(&wrapper.name)
                    .to_string(),
            );
        }
        let context = context.unwrap_or_else(|| STATIC_CONTEXT.clone());
        let instance = injector.loadPerContext(wrapper, &module, &context).await?;
        // The temporary root cannot outlive its owning module. If it was
        // removed while user code was suspended, do not publish a stale result.
        drop(self.upgrade()?);
        Ok(instance)
    }
}
