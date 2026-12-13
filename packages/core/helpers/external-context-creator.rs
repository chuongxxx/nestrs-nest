//! Native port of ExternalContextCreator. An explicit parameter factory replaces
//! JavaScript reflection and supports RPC/WS/custom transports without HTTP types.
use crate::{
    exceptions::{
        base_exception_filter::HttpError,
        external_exception_filter_context::ExternalExceptionFilterContext,
        external_exceptions_handler::{ExternalFilterMetadata, SelectedExternalFilter},
    },
    guards::guards_consumer::{Guard, GuardsConsumer},
    helpers::{
        context_utils::ContextUtils,
        execution_context_host::ExecutionContextHost,
        external_proxy::{ExternalCallback, ExternalFuture},
        interfaces::{ExternalHandlerMetadata, ParamMetadata, ParamsMetadata},
    },
    injector::{
        container::NestContainer,
        instance_wrapper::{ContextId, InjectionToken, Instance},
    },
    interceptors::interceptors_consumer::{CallHandler, InterceptorsConsumer, NestInterceptor},
    pipes::{
        params_token_factory::RouteParamtypes,
        pipes_consumer::{ArgumentMetadata, PipeFuture, PipeTransform, PipesConsumer},
    },
};
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::{
    any::TypeId,
    sync::{Arc, Weak},
};
pub trait ParamsFactory: Send + Sync {
    fn exchangeKeyForValue(
        &self,
        kind: RouteParamtypes,
        data: Option<String>,
        args: Vec<Instance>,
    ) -> PipeFuture;
}
#[derive(Clone, Copy)]
pub struct ExternalContextOptions {
    pub guards: bool,
    pub interceptors: bool,
    pub filters: bool,
}
impl Default for ExternalContextOptions {
    fn default() -> Self {
        Self {
            guards: true,
            interceptors: true,
            filters: true,
        }
    }
}
#[derive(Clone, Default)]
pub struct ExternalEnhancers {
    pub guards: Vec<Guard>,
    pub pipes: Vec<PipeTransform>,
    pub interceptors: Vec<NestInterceptor>,
    pub filters: Vec<ExternalFilterMetadata>,
    /// Ordered selected filter entries; the index refers to the merged list.
    pub selectedFilters: Vec<(usize, SelectedExternalFilter)>,
}
impl ExternalEnhancers {
    pub fn append(&mut self, mut next: Self) {
        self.guards.append(&mut next.guards);
        self.pipes.append(&mut next.pipes);
        self.interceptors.append(&mut next.interceptors);
        let offset = self.filters.len() + self.selectedFilters.len();
        for (index, _) in &mut next.selectedFilters {
            *index += offset;
        }
        self.filters.append(&mut next.filters);
        self.selectedFilters.append(&mut next.selectedFilters);
    }
}
pub type ExternalEnhancerFactory =
    Arc<dyn Fn(&crate::ModuleRef, &InjectionToken, &ContextId) -> ExternalEnhancers + Send + Sync>;
pub type ExternalParameterFactory = Arc<
    dyn Fn(&crate::ModuleRef, &InjectionToken, &ContextId) -> Result<ParamsMetadata, String>
        + Send
        + Sync,
>;
/// Separate class and method layers so explicit native composition preserves
/// class-before-method ordering. Factories bind DI enhancers to the live host.
#[derive(Clone)]
pub struct NativeExternalEnhancerMetadata {
    pub registrations: Vec<crate::interfaces::module_definition_interface::NativeProvider>,
    pub class: ExternalEnhancerFactory,
    pub methods: std::collections::BTreeMap<String, ExternalEnhancerFactory>,
    pub parameters: std::collections::BTreeMap<String, ExternalParameterFactory>,
}
/// Transport-independent filter, distinct from the HTTP response filter contract.
pub trait ExternalExceptionFilterClass:
    crate::interfaces::module_definition_interface::NativeInjectable
{
    fn catch(
        self: Arc<Self>,
        error: HttpError,
        host: ExecutionContextHost,
    ) -> crate::exceptions::external_exceptions_handler::ExternalFilterFuture;
    fn statuses() -> Vec<u16> {
        vec![]
    }
    fn exceptionTypes() -> Vec<TypeId> {
        vec![]
    }
}
#[doc(hidden)]
pub mod native_external_enhancers {
    use super::*;
    use crate::helpers::context_utils::{CanActivate, InterceptorClass, PipeTransformClass};
    use crate::guards::guards_context_creator::GuardsContextCreator;
    use crate::pipes::pipes_context_creator::PipesContextCreator;
    use crate::interceptors::interceptors_context_creator::InterceptorsContextCreator;
    macro_rules! binding {
        ($name:ident, $creator:ident, $get:ident, $kind:ident, $result:ty, |$($arg:ident),*| $method:ident($($param:ident),*)) => {
            pub fn $name<T: $kind>(module: crate::ModuleRef, host: InjectionToken, context: ContextId) -> $result {
                Arc::new(move |$($arg),*| {
                    let module = module.clone(); let host = host.clone(); let context = context.clone();
                    Box::pin(async move {
                        $creator.$get::<T>(&module, &host, &context).await?
                            .$method($($param),*).await
                    })
                })
            }
        }
    }
    binding!(guard, GuardsContextCreator, getGuardInstance, CanActivate, Guard, |args| canActivate(args));
    binding!(
        pipe, PipesContextCreator, getPipeInstance, PipeTransformClass,
        PipeTransform,
        |value, metadata| transform(value, metadata)
    );
    binding!(
        interceptor, InterceptorsContextCreator, getInterceptorInstance, InterceptorClass,
        NestInterceptor,
        |args, next| intercept(args, next)
    );
    /// Bind only an initialized filter belonging to this exact host/context.
    /// A missing instance must not shadow an earlier filter or be constructed
    /// as a side effect of an exception. The transport loads its entry host
    /// (and its enhancers) before creating this callback.
    pub fn filter<T: ExternalExceptionFilterClass>(
        module: crate::ModuleRef,
        host: InjectionToken,
        context: ContextId,
    ) -> Option<SelectedExternalFilter> {
        let instance =
            match module.getInitializedEnhancer(&InjectionToken::of::<T>(), &host, &context) {
                Ok(Some(instance)) => instance,
                Ok(None) => return None,
                Err(error) => {
                    eprintln!("[ExternalExceptionFilterContext] {error}");
                    return None;
                }
            };
        let instance = match instance.downcast::<T>() {
            Ok(instance) => instance,
            Err(_) => {
                eprintln!("[ExternalExceptionFilterContext] external filter type mismatch");
                return None;
            }
        };
        Some(SelectedExternalFilter {
            selector: crate::ExceptionFilterSelector {
                statuses: T::statuses(),
                types: T::exceptionTypes(),
            },
            func: Arc::new(move |error, args| {
                let instance = instance.clone();
                Box::pin(async move { instance.catch(error, args).await })
            }),
        })
    }
}
#[derive(Clone)]
pub struct ExternalContextDefinition {
    pub controller: TypeId,
    pub methodName: String,
    pub contextType: String,
    pub metadataKey: String,
    pub parameters: ParamsMetadata,
    pub paramsFactory: Option<Arc<dyn ParamsFactory>>,
    pub enhancers: ExternalEnhancers,
    pub options: ExternalContextOptions,
}
pub struct ExternalContextCreator {
    container: Weak<NestContainer>,
    externalFilters: std::sync::RwLock<Vec<SelectedExternalFilter>>,
}
impl ExternalContextCreator {
    pub fn new(container: &Arc<NestContainer>) -> Self {
        Self {
            container: Arc::downgrade(container),
            externalFilters: Default::default(),
        }
    }
    pub fn fromContainer(container: &Arc<NestContainer>) -> Self {
        Self::new(container)
    }
    pub fn getContextModuleKey(&self, class: Option<TypeId>) -> String {
        self.tryGetContextModuleKey(class).unwrap_or_default()
    }
    pub fn tryGetContextModuleKey(&self, class: Option<TypeId>) -> Result<String, String> {
        let Some((container, class)) = self.container.upgrade().zip(class) else {
            return Ok(String::new());
        };
        let _graph = container.tryGraphRead()?;
        Ok(container
            .getModules()
            .entries()
            .into_iter()
            .find(|(_, m)| m.hasProvider(&InjectionToken::Type(class)))
            .map(|(k, _)| k)
            .unwrap_or_default())
    }
    pub fn getHostModuleKey(
        &self,
        instance: &Instance,
        class: TypeId,
        inquirerId: Option<&str>,
    ) -> String {
        self.tryGetHostModuleKey(instance, class, inquirerId)
            .unwrap_or_default()
    }
    pub fn tryGetHostModuleKey(
        &self,
        instance: &Instance,
        class: TypeId,
        inquirerId: Option<&str>,
    ) -> Result<String, String> {
        let Some(container) = self.container.upgrade() else {
            return Ok(String::new());
        };
        let _graph = container.tryGraphRead()?;
        let modules = container.getModules().entries();
        let matches = |w: &crate::injector::instance_wrapper::InstanceWrapper| {
            !w.isDetached()
                && inquirerId.map_or_else(
                    || !w.isAlias() && w.instance().is_some_and(|v| Arc::ptr_eq(&v, instance)),
                    |id| w.id() == id,
                )
        };
        for (k, m) in &modules {
            if m.getProviderByKey(&InjectionToken::Type(class))
                .is_some_and(|w| matches(&w) && !w.isNotMetatype())
            {
                return Ok(k.clone());
            }
        }
        let mut fallback = String::new();
        for (k, m) in modules {
            for (_, w) in m.providers() {
                if matches(&w) {
                    if !w.isNotMetatype() {
                        return Ok(k);
                    }
                    if fallback.is_empty() {
                        fallback = k.clone();
                    }
                }
            }
        }
        Ok(fallback)
    }
    pub fn getMetadata(
        &self,
        definition: &ExternalContextDefinition,
    ) -> Result<Arc<ExternalHandlerMetadata>, String> {
        // Native callers may supply different closures/parameter descriptors for
        // the same class and method. Validate every definition; each created
        // callback captures its own immutable snapshot (no stale runtime cache).
        let params = self.exchangeKeysForValues(Self::getParamsMetadata(definition))?;
        let argsLength = params.iter().map(|p| p.index + 1).max().unwrap_or(0);
        let mut paramtypes = vec![None; argsLength];
        for p in &params {
            paramtypes[p.index] = p.metatype;
        }
        let value = ExternalHandlerMetadata {
            argsLength,
            paramtypes,
            params,
        };
        Ok(Arc::new(value))
    }
    pub fn exchangeKeysForValues(
        &self,
        metadata: &ParamsMetadata,
    ) -> Result<Vec<ParamMetadata>, String> {
        if metadata
            .iter()
            .any(|(index, p)| *index != p.index || p.index >= 1024)
        {
            return Err("invalid external parameter index".into());
        }
        Ok(metadata.values().cloned().collect())
    }
    pub async fn getParamValue(
        value: Instance,
        metadata: ArgumentMetadata,
        pipes: &[PipeTransform],
    ) -> Result<Instance, String> {
        if pipes.is_empty() {
            Ok(value)
        } else {
            PipesConsumer::default().apply(value, metadata, pipes).await
        }
    }
    pub async fn transformToResult(
        resultOrDeferred: ExternalFuture,
    ) -> Result<Instance, HttpError> {
        Self::resolveResult(resultOrDeferred.await?).await
    }
    /// External contexts have the same last-emission semantics as normal HTTP
    /// handlers. Streaming transports can consume NativeResultStream directly
    /// through their own adapter contract rather than this unary callback.
    async fn resolveResult(value: Instance) -> Result<Instance, HttpError> {
        let value = if let Some(stream) = value.downcast_ref::<crate::NativeResultStream>() {
            stream.lastValue().await.map_err(HttpError::Unknown)?
        } else {
            value
        };
        if let Some(failure) = value.downcast_ref::<crate::RouteFailure>() {
            return Err(failure.0.clone());
        }
        Ok(value)
    }
    pub fn createPipesFn(
        metadata: Arc<ExternalHandlerMetadata>,
        definition: Arc<ExternalContextDefinition>,
        callback: CallHandlerWithArgs,
        args: Vec<Instance>,
    ) -> CallHandler {
        Arc::new(move || {
            let metadata = metadata.clone();
            let definition = definition.clone();
            let callback = callback.clone();
            let args = args.clone();
            Box::pin(async move {
                // An undecorated native callback receives the original transport args.
                if metadata.params.is_empty() {
                    return callback(args).await;
                }
                let mut values = ContextUtils::createNullArray(metadata.argsLength);
                let contextFactory = ContextUtils.getContextFactory(
                    &definition.contextType,
                    Some(definition.controller),
                    Some(definition.methodName.clone()),
                );
                let mut pending = FuturesUnordered::new();
                let args = Arc::new(args);
                for p in &metadata.params {
                    let args = args.clone();
                    let definition = definition.clone();
                    let contextFactory = contextFactory.clone();
                    let p = p.clone();
                    pending.push(async move {
                        let value = Self::extractValue(&p, &definition, &contextFactory, &args).await?;
                        let mut pipes = definition.enhancers.pipes.clone();
                        pipes.extend(p.pipes.clone());
                        let value = Self::getParamValue(
                            value,
                            ArgumentMetadata {
                                metatype: p.metatype,
                                r#type: p.kind,
                                data: p.data.clone(),
                                schema: p.schema.clone(),
                            },
                            &pipes,
                        )
                        .await?;
                        Ok::<_, String>((p.index, value))
                    });
                }
                while let Some(result) = pending.next().await {
                    match result {
                        Ok((index, value)) if !value.is::<crate::RouteFailure>() => values[index] = value,
                        failure => {
                            // Like Promise.all, report the first failure without cancelling
                            // independent parameters or calling the transport handler.
                            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                                runtime.spawn(async move {
                                    while pending.next().await.is_some() {}
                                });
                            }
                            return failure.map(|(_, value)| value);
                        }
                    }
                }
                callback(values).await
            })
        })
    }
    pub fn getParamsMetadata(definition: &ExternalContextDefinition) -> &ParamsMetadata {
        &definition.parameters
    }
    async fn extractValue(
        p: &ParamMetadata,
        definition: &ExternalContextDefinition,
        contextFactory: &crate::helpers::context_utils::ContextFactory,
        args: &[Instance],
    ) -> Result<Instance, String> {
        if let Some(factory) = &p.factory {
            factory(p.data.clone(), contextFactory(args.to_vec())).await
        } else {
            definition
                .paramsFactory
                .as_ref()
                .ok_or("external parameter factory missing")?
                .exchangeKeyForValue(p.kind, p.data.clone(), args.to_vec())
                .await
        }
    }
    pub async fn createGuardsFn(
        definition: &ExternalContextDefinition,
        args: Vec<Instance>,
    ) -> Result<(), HttpError> {
        if !definition.options.guards {
            return Ok(());
        }
        if GuardsConsumer
            .tryActivate(
                &definition.enhancers.guards,
                args,
                Some(definition.controller),
                Some(definition.methodName.clone()),
                Some(&definition.contextType),
            )
            .await
            .map_err(HttpError::Unknown)?
        {
            Ok(())
        } else {
            Err(nest_common::ForbiddenException::new(crate::guards::FORBIDDEN_MESSAGE).into())
        }
    }
    pub fn create(
        &self,
        definition: ExternalContextDefinition,
        callback: CallHandlerWithArgs,
    ) -> Result<ExternalCallback, String> {
        let metadata = self.getMetadata(&definition)?;
        if metadata.params.iter().any(|p| p.factory.is_none()) && definition.paramsFactory.is_none()
        {
            return Err("external parameter factory missing".into());
        }
        let mut selected: Vec<SelectedExternalFilter> = definition
            .enhancers
            .filters
            .iter()
            .cloned()
            .map(Into::into)
            .collect();
        for (index, filter) in &definition.enhancers.selectedFilters {
            if *index > selected.len() {
                return Err("invalid external filter position".into());
            }
            selected.insert(*index, filter.clone());
        }
        let definition = Arc::new(definition);
        let logger_container = self.container.clone();
        let logger: crate::errors::exception_handler::LogSink = Arc::new(move |message| {
            if let Some(container) = logger_container.upgrade() {
                container.logger().log(message);
            }
        });
        let filters =
            Arc::new(ExternalExceptionFilterContext.createSelected(&selected, Some(logger)));
        Ok(Arc::new(move |args| {
            let metadata = metadata.clone();
            let definition = definition.clone();
            let callback = callback.clone();
            let filters = filters.clone();
            Box::pin(async move {
                let result = crate::helpers::rethrow::invoke_callback(|| async {
                    Self::createGuardsFn(&definition, args.clone()).await?;
                    let handler =
                        Self::createPipesFn(metadata, definition.clone(), callback, args.clone());
                    let interceptors = if definition.options.interceptors {
                        definition.enhancers.interceptors.clone()
                    } else {
                        vec![]
                    };
                    InterceptorsConsumer
                        .intercept(
                            interceptors,
                            args.clone(),
                            Some(definition.controller),
                            Some(definition.methodName.clone()),
                            handler,
                            Some(&definition.contextType),
                        )
                        .await
                        .map_err(HttpError::Unknown)
                })
                .await;
                let result = match result {
                    Ok(Ok(value)) => Self::resolveResult(value).await,
                    Ok(Err(error)) => Err(error),
                    Err(error) => Err(HttpError::Unknown(error)),
                };
                match result {
                    Err(error) if definition.options.filters => {
                        let mut host = ExecutionContextHost::new(
                            args,
                            Some(definition.controller),
                            Some(definition.methodName.clone()),
                        );
                        host.setType(&definition.contextType);
                        filters.next(error, host).await
                    }
                    other => other,
                }
            })
        }))
    }
    /// Register external-transport filters, separately from HTTP response filters.
    pub fn useGlobalExternalFilters(&self, filters: Vec<ExternalFilterMetadata>) {
        self.useGlobalSelectedExternalFilters(filters.into_iter().map(Into::into).collect());
    }
    pub fn useGlobalSelectedExternalFilters(&self, filters: Vec<SelectedExternalFilter>) {
        self.externalFilters.write().unwrap().extend(filters);
    }
    /// Resolve declarative enhancers from the exact provider/controller host.
    /// Transport adapters with multiple registrations of one class must supply
    /// their actual module and token, rather than selecting by class name.
    /// Resolve the entry host in `context` before calling this method. In
    /// particular, a class filter that was not initialized for that host is
    /// omitted, never instantiated by the exception path.
    pub async fn createForHostInContext(
        &self,
        mut definition: ExternalContextDefinition,
        callback: CallHandlerWithArgs,
        module_key: &str,
        host: &InjectionToken,
        context: &ContextId,
        inheritGlobal: bool,
    ) -> Result<ExternalCallback, String> {
        let container = self.container.upgrade().ok_or("container dropped")?;
        let (module, plans) = {
            let _graph = container.tryGraphRead()?;
            let module = container
                .getModuleByKey(module_key)
                .ok_or("external host module missing")?;
            let controller =
                module.getWrapper(host, crate::injector::module::HostCollection::Controllers);
            let is_controller = controller.is_some();
            let wrapper = controller
                .or_else(|| module.getProviderByKey(host))
                .ok_or("external host missing")?;
            if wrapper.isDetached() || wrapper.class_ref() != Some(definition.controller) {
                return Err("external host class mismatch".into());
            }
            let metadata = container
                .metadata(module_key)
                .ok_or("external host metadata missing")?;
            let declarations = if is_controller {
                &metadata.controllers
            } else {
                &metadata.providers
            };
            let plans = declarations
                .iter()
                .rev()
                .find(|p| &p.registration.token == host)
                .map(|p| p.external_enhancers.clone())
                .unwrap_or_default();
            (module, plans)
        };
        let module_ref = crate::ModuleRef::new(&container, &module);
        let mut enhancers = ExternalEnhancers::default();
        for plan in &plans {
            enhancers.append((plan.class)(&module_ref, host, context));
        }
        for plan in &plans {
            if let Some(method) = plan.methods.get(&definition.methodName) {
                enhancers.append(method(&module_ref, host, context));
            }
        }
        // Parent layers are applied in declaration order. Explicit transport
        // metadata overrides a generated parameter at the same index.
        let mut parameters = ParamsMetadata::new();
        for plan in &plans {
            if let Some(factory) = plan.parameters.get(&definition.methodName) {
                parameters.extend(factory(&module_ref, host, context)?);
            }
        }
        parameters.append(&mut definition.parameters);
        definition.parameters = parameters;
        enhancers.append(definition.enhancers);
        definition.enhancers = enhancers;
        self.createInContext(definition, callback, context, inheritGlobal)
            .await
    }
    /// Create a callback for one native DI request context. Scoped bindings are
    /// resolved in that context; do not reuse this callback for independent requests.
    pub async fn createInContext(
        &self,
        mut definition: ExternalContextDefinition,
        callback: CallHandlerWithArgs,
        context: &ContextId,
        inheritGlobal: bool,
    ) -> Result<ExternalCallback, String> {
        if inheritGlobal {
            use crate::constants::EnhancerSubtype as K;
            let config = self
                .container
                .upgrade()
                .ok_or("container dropped")?
                .applicationConfig();
            use crate::guards::guards_context_creator::GuardsContextCreator;
            use crate::pipes::pipes_context_creator::PipesContextCreator;
            use crate::interceptors::interceptors_context_creator::InterceptorsContextCreator;
            if definition.options.guards {
                let mut guards = GuardsContextCreator.getGlobalMetadataInContext(&config, context, false).await?;
                guards.append(&mut definition.enhancers.guards);
                definition.enhancers.guards = guards;
            }
            let mut pipes = PipesContextCreator.getGlobalMetadataInContext(&config, context, false).await?;
            pipes.append(&mut definition.enhancers.pipes);
            definition.enhancers.pipes = pipes;
            if definition.options.interceptors {
                let mut interceptors = InterceptorsContextCreator.getGlobalMetadataInContext(&config, context, false).await?;
                interceptors.append(&mut definition.enhancers.interceptors);
                definition.enhancers.interceptors = interceptors;
            }
            if definition.options.filters {
                // APP_FILTER may supply a transport-specific filter contract.
                // HTTP-only filters are not callable in an external transport.
                fn external_filter(value: &Instance) -> Option<SelectedExternalFilter> {
                    value
                        .downcast_ref::<SelectedExternalFilter>()
                        .cloned()
                        .or_else(|| {
                            value
                                .downcast_ref::<ExternalFilterMetadata>()
                                .cloned()
                                .map(Into::into)
                        })
                }
                let mut globals: Vec<_> = config
                    .getGlobalFilters()
                    .iter()
                    .filter_map(external_filter)
                    .collect();
                globals.extend(self.externalFilters.read().unwrap().iter().cloned());
                // The native application pipeline uses one root inquirer for
                // APP_* bindings per context. Resolve on entry, not on error.
                // A static callback without a request must not construct a
                // request-scoped global filter.
                if context != &*crate::injector::constants::STATIC_CONTEXT {
                    for binding in config.getScopedApplicationEnhancers(K::Filter) {
                        let value = binding.resolve(context).await?;
                        if let Some(filter) = external_filter(&value) {
                            globals.push(filter);
                        }
                    }
                }
                let mut filters = ExternalEnhancers {
                    selectedFilters: globals.into_iter().enumerate().collect(),
                    ..Default::default()
                };
                filters.append(definition.enhancers);
                definition.enhancers = filters;
            }
        }
        self.create(definition, callback)
    }
    /// Typed external handler errors are routed to external exception filters.
    pub fn createTyped(
        &self,
        definition: ExternalContextDefinition,
        callback: ExternalCallback,
    ) -> Result<ExternalCallback, String> {
        self.create(
            definition,
            Arc::new(move |args| {
                let callback = callback.clone();
                Box::pin(async move {
                    match callback(args).await {
                        Ok(v) => Ok(v),
                        Err(error) => Ok(Arc::new(crate::RouteFailure(error)) as Instance),
                    }
                })
            }),
        )
    }
    pub fn registerRequestProvider(
        &self,
        request: Instance,
        contextId: &ContextId,
    ) -> Result<(), String> {
        self.container
            .upgrade()
            .ok_or("container dropped")?
            .registerRequestProvider(request, contextId)
    }
}
pub type CallHandlerWithArgs = Arc<
    dyn Fn(Vec<Instance>) -> crate::interceptors::interceptors_consumer::InterceptorFuture
        + Send
        + Sync,
>;
