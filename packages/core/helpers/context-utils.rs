pub use crate::router::router_execution_context::ParamProperties;
use crate::{
    helpers::{
        class_ref_registry,
        execution_context_host::{ContextArgument, ExecutionContextHost},
    },
    injector::instance_wrapper::{InjectionToken, Instance},
    pipes::{params_token_factory::RouteParamtypes, pipes_consumer::PipeFuture},
    router::router_execution_context::HandlerMetadata,
    services::reflector_service::{MetadataTarget, MetadataValue, Reflector},
};
use std::{any::TypeId, sync::Arc};
pub type ContextFactory = Arc<dyn Fn(Vec<ContextArgument>) -> ExecutionContextHost + Send + Sync>;
pub use nest_common::contracts::parameter_decorator::{
    CustomParamFactory, ParameterMetadataEnhancer, customParamWithData,
};
pub type CustomExtractor = Arc<dyn Fn(Vec<ContextArgument>) -> PipeFuture + Send + Sync>;
pub type ParamDecoratorEnhancer =
    nest_common::contracts::parameter_decorator::ParamDecoratorEnhancer<HandlerMetadata>;
pub type NativeParamDecorator =
    nest_common::contracts::parameter_decorator::NativeParamDecorator<HandlerMetadata>;
pub fn createParamDecorator(
    factory: CustomParamFactory,
    enhancers: Vec<ParamDecoratorEnhancer>,
) -> NativeParamDecorator {
    nest_common::createParamDecorator(factory, enhancers)
}
pub fn createTransportParamDecorator(
    factory: CustomParamFactory,
    enhancers: Vec<ParameterMetadataEnhancer>,
) -> NativeParamDecorator {
    nest_common::createTransportParamDecorator(factory, enhancers)
}
impl nest_common::contracts::parameter_decorator::ParameterTarget for HandlerMetadata {
    fn attachCustomParam(
        &mut self,
        index: usize,
        factory: &CustomParamFactory,
        parameterEnhancers: &[ParameterMetadataEnhancer],
    ) {
        self.customParams.insert(index, factory.clone());
        // Project only the transport-neutral fields. HTTP-only callbacks still
        // receive the full route descriptor as before.
        if !parameterEnhancers.is_empty()
            && let Some(param) = self.params.iter_mut().find(|param| param.index == index)
        {
            let mut shared = crate::helpers::interfaces::ParamMetadata {
                index,
                kind: param.kind,
                data: param.data.clone(),
                metatype: param.metatype,
                pipes: param.pipes.clone(),
                schema: self.parameterSchemas.get(&index).cloned().or_else(||param.schema.clone()),
                factory: Some(factory.clone()),
            };
            for enhancer in parameterEnhancers {
                enhancer(&mut shared);
            }
            // Parameter identity belongs to the declaring method; metadata
            // callbacks may change data, pipes, type, schema and factory.
            param.data = shared.data;
            param.metatype = shared.metatype;
            param.pipes = shared.pipes;
            param.schema = shared.schema.clone();
            match shared.schema {
                Some(schema) => {
                    self.parameterSchemas.insert(index, schema);
                }
                None => {
                    self.parameterSchemas.remove(&index);
                }
            }
            if let Some(factory) = shared.factory {
                self.customParams.insert(index, factory);
            }
        }
    }
}
/// Native counterpart of upstream's metadata utilities. Macro-generated metadata
/// contains explicit type IDs, not JavaScript design:paramtypes reflection.
#[derive(Default)]
pub struct ContextUtils;
impl ContextUtils {
    pub fn warnOnMissingParamtypes(metadata: &HandlerMetadata, controller: &str) {
        use crate::router::router_execution_context::{HandlerCallback, RouterExecutionContext};
        use nest_common::pipes::validation_pipe::ValidationPipe;
        if metadata.params.iter().any(|param| param.metatype.is_some()) {
            return;
        }
        let skipped = metadata.params.iter().any(|param| {
            if param.kind == RouteParamtypes::Custom || !RouterExecutionContext::isPipeable(param.kind) {
                return false;
            }
            let mut found = false;
            for expected in metadata.pipes.iter().chain(&param.pipes)
                .filter_map(ValidationPipe::expectedTypeConfigured)
            {
                if expected { return false; }
                found = true;
            }
            found
        });
        if !skipped { return; }
        type HandlerRef = std::sync::Weak<<HandlerCallback as std::ops::Deref>::Target>;
        static WARNED: std::sync::Mutex<Vec<HandlerRef>> = std::sync::Mutex::new(Vec::new());
        let key = Arc::downgrade(&metadata.handler);
        {
            let mut handlers = WARNED.lock().unwrap();
            handlers.retain(|handler| handler.strong_count() != 0);
            if handlers.iter().any(|handler| handler.ptr_eq(&key)) { return; }
            handlers.push(key);
        }
        nest_common::Logger::new("ContextUtils").warn(format!(
            "ValidationPipe cannot validate {}.{} without parameter metadata. Supply a parameter type or expectedType.",
            controller, metadata.methodName
        ));
    }
    pub fn mapParamType(&self, key: &str) -> String {
        key.split(':').next().unwrap_or_default().to_owned()
    }
    pub fn reflectCallbackParamtypes(
        &self,
        metadata: &HandlerMetadata,
    ) -> Result<Vec<Option<TypeId>>, String> {
        let mut values = vec![None; Self::getArgumentsLength(&metadata.params)?];
        for param in &metadata.params {
            values[param.index] = param.metatype;
        }
        Ok(values)
    }
    pub fn reflectCallbackMetadata(
        &self,
        reflector: &Reflector,
        instance: &Instance,
        methodName: &str,
        metadataKey: &str,
    ) -> Option<MetadataValue> {
        reflector.get(
            metadataKey,
            &MetadataTarget {
                token: InjectionToken::Type(self.getParamsHost(instance, methodName)),
                method: Some(methodName.into()),
            },
        )
    }
    pub fn reflectPassthrough(&self, metadata: &HandlerMetadata) -> bool {
        metadata.responsePassthrough || metadata
            .params
            .iter()
            .any(|p| p.kind == RouteParamtypes::Response)
            && !metadata.responseHandled
    }
    fn getParamsHost(&self, instance: &Instance, methodName: &str) -> TypeId {
        class_ref_registry::getParamsHost(class_ref_registry::getClassRef(instance), methodName)
    }
    pub fn getArgumentsLength(params: &[ParamProperties]) -> Result<usize, String> {
        let mut seen = std::collections::HashSet::new();
        if params
            .iter()
            .any(|p| p.index >= 1024 || !seen.insert(p.index))
        {
            return Err("invalid or duplicate route parameter index".into());
        }
        Ok(params.iter().map(|p| p.index + 1).max().unwrap_or(0))
    }
    pub fn createNullArray(length: usize) -> Vec<Instance> {
        (0..length)
            .map(|_| Arc::new(crate::adapters::HttpValue::Null) as Instance)
            .collect()
    }
    pub fn mergeParamsMetatypes(
        &self,
        properties: &[ParamProperties],
        paramtypes: Option<&[Option<TypeId>]>,
    ) -> Vec<ParamProperties> {
        properties
            .iter()
            .cloned()
            .map(|mut p| {
                if let Some(types) = paramtypes {
                    p.metatype = types.get(p.index).copied().flatten();
                }
                p
            })
            .collect()
    }
    pub fn getCustomFactory(
        &self,
        factory: CustomParamFactory,
        data: Option<String>,
        contextFactory: ContextFactory,
    ) -> CustomExtractor {
        Arc::new(move |args| factory(data.clone(), contextFactory(args)))
    }
    pub fn getContextFactory(
        &self,
        contextType: &str,
        instance: Option<TypeId>,
        callback: Option<String>,
    ) -> ContextFactory {
        let kind = contextType.to_owned();
        Arc::new(move |args| {
            let mut context = ExecutionContextHost::new(args, instance, callback.clone());
            context.setType(&kind);
            context
        })
    }
}

use crate::{
    adapters::{HttpRequest, ResponseRef},
    exceptions::base_exception_filter::HttpError,
    guards::guards_consumer::GuardFuture,
    interceptors::interceptors_consumer::{CallHandler, InterceptorFuture},
    interfaces::module_definition_interface::NativeInjectable,
    pipes::pipes_consumer::PipeArgumentMetadata,
    router::interfaces::exceptions_filter_interface::FilterFuture,
};

pub trait CanActivate: NativeInjectable {
    fn canActivate(self: Arc<Self>, context: ExecutionContextHost) -> GuardFuture;
}
impl<T: nest_common::CanActivate + NativeInjectable> CanActivate for T {
    fn canActivate(self: Arc<Self>, context: ExecutionContextHost) -> GuardFuture {
        nest_common::CanActivate::canActivate(self, context)
    }
}

pub trait PipeTransformClass: NativeInjectable {
    fn transform(self: Arc<Self>, value: Instance, metadata: PipeArgumentMetadata) -> PipeFuture;
}
impl<T: nest_common::PipeTransformClass + NativeInjectable> PipeTransformClass for T {
    fn transform(self: Arc<Self>, value: Instance, metadata: PipeArgumentMetadata) -> PipeFuture {
        nest_common::PipeTransformClass::transform(self, value, metadata)
    }
}

pub trait InterceptorClass: NativeInjectable {
    fn intercept(
        self: Arc<Self>,
        context: ExecutionContextHost,
        next: CallHandler,
    ) -> InterceptorFuture;
}
impl<T: nest_common::InterceptorClass + NativeInjectable> InterceptorClass for T {
    fn intercept(
        self: Arc<Self>,
        context: ExecutionContextHost,
        next: CallHandler,
    ) -> InterceptorFuture {
        nest_common::InterceptorClass::intercept(self, context, next)
    }
}

pub trait ExceptionFilterClass: NativeInjectable {
    fn catch(
        self: Arc<Self>,
        error: HttpError,
        request: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> FilterFuture;
    fn statuses() -> Vec<u16> {
        Vec::new()
    }
    fn exceptionTypes() -> Vec<TypeId> {
        Vec::new()
    }
}
impl<T: nest_common::ExceptionFilterClass + NativeInjectable> ExceptionFilterClass for T {
    fn catch(
        self: Arc<Self>,
        error: HttpError,
        request: Arc<HttpRequest>,
        response: ResponseRef,
    ) -> FilterFuture {
        nest_common::ExceptionFilterClass::catch(self, error, request, response)
    }
    fn statuses() -> Vec<u16> {
        <T as nest_common::ExceptionFilterClass>::statuses()
    }
    fn exceptionTypes() -> Vec<TypeId> {
        <T as nest_common::ExceptionFilterClass>::exceptionTypes()
    }
}
pub mod native_enhancers {
    use super::{CanActivate, ExceptionFilterClass, InterceptorClass, PipeTransformClass};
    use crate::{
        guards::guards_consumer::Guard,
        injector::{
            instance_wrapper::{ContextId, InjectionToken},
            module_ref::ModuleRef,
        },
        interceptors::interceptors_consumer::NestInterceptor,
        pipes::pipes_consumer::PipeTransform,
        router::interfaces::exceptions_filter_interface::{
            ExceptionFilterMetadata, SelectedExceptionFilter,
        },
    };
    use std::sync::Arc;
    pub type Binder<T> = Arc<dyn Fn(&ContextId) -> T + Send + Sync>;
    #[derive(Clone)]
    pub enum Binding {
        Guard(usize, Binder<Guard>),
        Pipe(Option<usize>, usize, Binder<PipeTransform>),
        Interceptor(usize, Binder<NestInterceptor>),
        Filter(usize, Binder<ExceptionFilterMetadata>),
        SelectedFilter(usize, Binder<SelectedExceptionFilter>),
        /// DI filter selection may yield no instance after failed initialization.
        InitializedFilter(
            usize,
            Binder<Result<Option<SelectedExceptionFilter>, String>>,
        ),
    }
    pub fn guard<T: CanActivate, C: 'static>(module: ModuleRef, index: usize) -> Binding {
        guard_for::<T>(module, InjectionToken::of::<C>(), index)
    }
    pub fn guard_for<T: CanActivate>(
        module: ModuleRef,
        host: InjectionToken,
        index: usize,
    ) -> Binding {
        Binding::Guard(
            index,
            Arc::new(move |context| {
                let module = module.clone();
                let host = host.clone();
                let context = context.clone();
                Arc::new(move |args| {
                    let module = module.clone();
                    let host = host.clone();
                    let context = context.clone();
                    Box::pin(async move {
                        crate::guards::guards_context_creator::GuardsContextCreator
                            .getGuardInstance::<T>(&module, &host, &context).await?
                            .canActivate(args)
                            .await
                    })
                })
            }),
        )
    }
    pub fn pipe<T: PipeTransformClass, C: 'static>(
        module: ModuleRef,
        parameter: Option<usize>,
        index: usize,
    ) -> Binding {
        pipe_for::<T>(module, InjectionToken::of::<C>(), parameter, index)
    }
    pub fn pipe_for<T: PipeTransformClass>(
        module: ModuleRef,
        host: InjectionToken,
        parameter: Option<usize>,
        index: usize,
    ) -> Binding {
        Binding::Pipe(
            parameter,
            index,
            Arc::new(move |context| {
                let module = module.clone();
                let host = host.clone();
                let context = context.clone();
                Arc::new(move |value, args| {
                    let module = module.clone();
                    let host = host.clone();
                    let context = context.clone();
                    Box::pin(async move {
                        crate::pipes::pipes_context_creator::PipesContextCreator
                            .getPipeInstance::<T>(&module, &host, &context).await?
                            .transform(value, args)
                            .await
                    })
                })
            }),
        )
    }
    pub fn interceptor<T: InterceptorClass, C: 'static>(
        module: ModuleRef,
        index: usize,
    ) -> Binding {
        interceptor_for::<T>(module, InjectionToken::of::<C>(), index)
    }
    pub fn interceptor_for<T: InterceptorClass>(
        module: ModuleRef,
        host: InjectionToken,
        index: usize,
    ) -> Binding {
        Binding::Interceptor(
            index,
            Arc::new(move |context| {
                let module = module.clone();
                let host = host.clone();
                let context = context.clone();
                Arc::new(move |args, next| {
                    let module = module.clone();
                    let host = host.clone();
                    let context = context.clone();
                    Box::pin(async move {
                        crate::interceptors::interceptors_context_creator::InterceptorsContextCreator
                            .getInterceptorInstance::<T>(&module, &host, &context).await?
                            .intercept(args, next)
                            .await
                    })
                })
            }),
        )
    }
    pub fn selected_filter(filter: impl Into<SelectedExceptionFilter>, index: usize) -> Binding {
        let filter = filter.into();
        Binding::SelectedFilter(index, Arc::new(move |_| filter.clone()))
    }
    pub fn filter<T: ExceptionFilterClass, C: 'static>(module: ModuleRef, index: usize) -> Binding {
        filter_for::<T>(module, InjectionToken::of::<C>(), index)
    }
    pub fn filter_for<T: ExceptionFilterClass>(
        module: ModuleRef,
        host: InjectionToken,
        index: usize,
    ) -> Binding {
        Binding::InitializedFilter(
            index,
            Arc::new(move |context| {
                crate::exceptions::base_exception_filter_context::BaseExceptionFilterContext
                    .getFilterInstance::<T>(&module, &host, context)
            }),
        )
    }
}
