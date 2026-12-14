use nest_core::{
    CallHandlerWithArgs, ExternalContextCreator, ExternalContextDefinition, ModuleRef,
    NestApplicationContext,
    helpers::{
        context_id_factory::{ContextIdFactory, RequestContext},
        external_proxy::ExternalCallback,
    },
    injector::{
        instance_wrapper::{ContextId, InjectionToken, Instance},
        module::HostCollection,
    },
};
use std::{any::TypeId, marker::PhantomData, sync::Arc};

/// Bound to the selected module. Keep only weak references to the application.
pub struct WsContextCreator<T> {
    module: ModuleRef,
    key: String,
    creator: ExternalContextCreator,
    token: InjectionToken,
    definition: ExternalContextDefinition,
    durable: bool,
    inherit_global: bool,
    host: PhantomData<fn() -> T>,
}
impl<T: Send + Sync + 'static> WsContextCreator<T> {
    pub fn new(app: &NestApplicationContext, method: impl Into<String>) -> Result<Self, String> {
        let container = app.container();
        let key = app.selectedModuleKey();
        let module = container
            .getModuleByKey(&key)
            .ok_or("Selected module not found")?;
        let token = InjectionToken::of::<T>();
        let wrapper = module
            .getWrapper(&token, HostCollection::Providers)
            .ok_or("Gateway provider missing from selected module")?;
        let definition = ExternalContextDefinition {
            controller: TypeId::of::<T>(),
            methodName: method.into(),
            contextType: "ws".into(),
            metadataKey: crate::constants::PARAM_ARGS_METADATA.into(),
            parameters: Default::default(),
            paramsFactory: None,
            enhancers: Default::default(),
            options: Default::default(),
        };
        Ok(Self {
            module: ModuleRef::new(container, &module),
            key,
            creator: ExternalContextCreator::new(container),
            definition,
            durable: wrapper.isDependencyTreeDurable(),
            token,
            host: PhantomData,
            inherit_global: true,
        })
    }
    pub fn inheritGlobal(mut self, enabled: bool) -> Self {
        self.inherit_global = enabled;
        self
    }
    pub fn metadata(&mut self) -> &mut ExternalContextDefinition {
        &mut self.definition
    }
    pub fn getContextId(&self, client: &crate::GatewayClient) -> Result<ContextId, String> {
        client.getContextId(|request| {
            let request = Arc::new(request) as Instance;
            let input = RequestContext {
                value: request.clone(),
                context_id: None,
                nested_context_ids: Default::default(),
            };
            let id = ContextIdFactory::getByRequestDefault(Some(&input));
            let value = if self.durable {
                id.payload().unwrap_or(request)
            } else {
                request
            };
            self.module.registerRequestByContextId(value, &id)?;
            Ok(id)
        })
    }
    pub fn singleton(&self) -> Result<Arc<T>, String> {
        self.module
            .get(&self.token, Default::default())?
            .one()?
            .downcast::<T>()
            .map_err(|_| "Invalid static gateway".into())
    }
    pub async fn resolve(&self, id: &ContextId) -> Result<Arc<T>, String> {
        let host = self
            .module
            .resolve(&self.token, Some(id.clone()), Default::default())
            .await?
            .one()?;
        host.downcast::<T>()
            .map_err(|_| "Unexpected ws host type".into())
    }
    pub async fn create(
        &self,
        id: &ContextId,
        bind: impl FnOnce(Arc<T>) -> CallHandlerWithArgs,
    ) -> Result<ExternalCallback, String> {
        let host = self.resolve(id).await?;
        self.creator
            .createForHostInContext(
                self.definition.clone(),
                bind(host),
                &self.key,
                &self.token,
                id,
                self.inherit_global,
            )
            .await
    }
}
