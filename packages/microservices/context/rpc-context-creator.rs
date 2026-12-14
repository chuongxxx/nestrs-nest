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
pub struct RpcContextCreator<T> {
    config: std::sync::Weak<nest_core::ApplicationConfig>,
    module: ModuleRef,
    key: String,
    creator: ExternalContextCreator,
    token: InjectionToken,
    definition: ExternalContextDefinition,
    durable: bool,
    inherit_global: bool,
    host: PhantomData<fn() -> T>,
    controller: bool,
}
impl<T: Send + Sync + 'static> RpcContextCreator<T> {
    pub fn new(app: &NestApplicationContext, method: impl Into<String>) -> Result<Self, String> {
        let container = app.container();
        let key = app.selectedModuleKey();
        let module = container
            .getModuleByKey(&key)
            .ok_or("Selected module not found")?;
        let token = InjectionToken::of::<T>();
        let found = module.getWrapper(&token, HostCollection::Controllers);
        let controller = found.is_some();
        let wrapper = found
            .or_else(|| module.getProviderByKey(&token))
            .ok_or("RPC host missing from selected module")?;
        let definition = ExternalContextDefinition {
            controller: TypeId::of::<T>(),
            methodName: method.into(),
            contextType: "rpc".into(),
            metadataKey: crate::constants::PARAM_ARGS_METADATA.into(),
            parameters: Default::default(),
            paramsFactory: None,
            enhancers: Default::default(),
            options: Default::default(),
        };
        Ok(Self {
            config: Arc::downgrade(&app.applicationConfig()),
            module: ModuleRef::new(container, &module),
            key,
            creator: ExternalContextCreator::new(container),
            definition,
            durable: wrapper.isDependencyTreeDurable(),
            token,
            host: PhantomData,
            inherit_global: true,
            controller,
        })
    }
    pub fn inheritGlobal(mut self, enabled: bool) -> Self {
        self.inherit_global = enabled;
        self
    }
    pub fn metadata(&mut self) -> &mut ExternalContextDefinition {
        &mut self.definition
    }
    pub fn getContextId(&self, request: crate::RequestContextHost) -> Result<ContextId, String> {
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
    }
    pub async fn resolve(&self, id: &ContextId) -> Result<Arc<T>, String> {
        let host = if self.controller {
            self.module.resolveController(&self.token, id).await?
        } else {
            self.module
                .resolve(&self.token, Some(id.clone()), Default::default())
                .await?
                .one()?
        };
        host.downcast::<T>()
            .map_err(|_| "Unexpected rpc host type".into())
    }
    pub async fn create(
        &self,
        id: &ContextId,
        bind: impl FnOnce(Arc<T>) -> CallHandlerWithArgs,
    ) -> Result<ExternalCallback, String> {
        let host = self.resolve(id).await?;
        let mut callback = self
            .creator
            .createForHostInContext(
                self.definition.clone(),
                bind(host),
                &self.key,
                &self.token,
                id,
                self.inherit_global,
            )
            .await?;
        if self.inherit_global
            && let Some(config) = self.config.upgrade()
        {
            for hook in config.getGlobalPreRequestHooks().into_iter().rev() {
                let hook = hook
                    .downcast::<nest_common::PreRequestHook>()
                    .map_err(|_| "Invalid RPC preRequest hook")?;
                let inner = callback;
                let label = self.definition.methodName.clone();
                callback = Arc::new(move |args| {
                    let mut ctx =
                        nest_core::helpers::execution_context_host::ExecutionContextHost::new(
                            args.clone(),
                            Some(TypeId::of::<T>()),
                            Some(label.clone()),
                        );
                    ctx.setType("rpc");
                    let inner = inner.clone();
                    hook(ctx, Arc::new(move || inner(args.clone())))
                });
            }
        }
        Ok(callback)
    }
}
