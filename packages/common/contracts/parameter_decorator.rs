use super::{
    execution_context_host::ExecutionContextHost, parameter_metadata::ParamMetadata,
    pipe::PipeFuture,
};
use crate::enums::route_paramtypes::RouteParamtypes;
use std::sync::Arc;
pub type CustomParamFactory =
    Arc<dyn Fn(Option<String>, ExecutionContextHost) -> PipeFuture + Send + Sync>;
/// Bind typed custom decorator data once when building a route descriptor.
/// The same per-request execution context and parameter-pipe pipeline are used
/// as for the string-data compatibility API.
pub fn customParamWithData<T, F>(data: T, factory: F) -> CustomParamFactory
where
    T: Clone + Send + Sync + 'static,
    F: Fn(T, ExecutionContextHost) -> PipeFuture + Send + Sync + 'static,
{
    Arc::new(move |_, context| factory(data.clone(), context))
}
/// Compile-time route-descriptor enhancer. Invoked once per decorated parameter
/// when the handler descriptor is built, never once per request.
pub type ParamDecoratorEnhancer<M> = Arc<dyn Fn(&mut M, usize) + Send + Sync>;
/// Transport-neutral metadata callbacks, reusable by HTTP and RPC/WS.
pub type ParameterMetadataEnhancer = Arc<dyn Fn(&mut ParamMetadata) + Send + Sync>;
pub struct NativeParamDecorator<M> {
    factory: CustomParamFactory,
    enhancers: Vec<ParamDecoratorEnhancer<M>>,
    parameterEnhancers: Vec<ParameterMetadataEnhancer>,
    externalEnhancers: Option<Vec<ParameterMetadataEnhancer>>,
}
/// Native equivalent of createParamDecorator(factory, enhancers). The explicit
/// typed descriptor replaces mutating a JavaScript prototype with Reflect.
pub fn createParamDecorator<M>(
    factory: CustomParamFactory,
    enhancers: Vec<ParamDecoratorEnhancer<M>>,
) -> NativeParamDecorator<M> {
    NativeParamDecorator {
        factory,
        enhancers,
        parameterEnhancers: vec![],
        externalEnhancers: None,
    }
}
/// Create a custom decorator with one shared parameter-metadata contract for
/// HTTP and external transports, rather than mutating an HTTP route descriptor.
pub fn createTransportParamDecorator<M>(
    factory: CustomParamFactory,
    enhancers: Vec<ParameterMetadataEnhancer>,
) -> NativeParamDecorator<M> {
    NativeParamDecorator {
        factory,
        enhancers: vec![],
        parameterEnhancers: enhancers,
        externalEnhancers: Some(vec![]),
    }
}
impl<M> NativeParamDecorator<M> {
    /// Explicit equivalent of legacy HTTP-only callbacks for external handlers.
    pub fn withExternalEnhancers(mut self, enhancers: Vec<ParameterMetadataEnhancer>) -> Self {
        self.externalEnhancers = Some(enhancers);
        self
    }
    pub fn applyExternal(&self, parameter: &mut ParamMetadata) -> Result<(), String> {
        if !self.enhancers.is_empty() && self.externalEnhancers.is_none() {
            return Err(
                "HTTP-only decorator enhancer requires an explicit external adaptation".into(),
            );
        }
        let index = parameter.index;
        parameter.factory = Some(self.factory.clone());
        for enhancer in self
            .parameterEnhancers
            .iter()
            .chain(self.externalEnhancers.iter().flatten())
        {
            enhancer(parameter);
        }
        if parameter.index != index
            || parameter.kind != RouteParamtypes::Custom
            || parameter.factory.is_none()
        {
            return Err("custom decorator enhancer changed external parameter identity".into());
        }
        Ok(())
    }
    #[doc(hidden)]
    pub fn apply_if_shared_external(&self, parameter: &mut ParamMetadata) -> Result<bool, String> {
        if self.externalEnhancers.is_none() {
            return Ok(false);
        }
        self.applyExternal(parameter)?;
        Ok(true)
    }
    pub fn apply(&self, metadata: &mut M, index: usize)
    where
        M: ParameterTarget,
    {
        metadata.attachCustomParam(index, &self.factory, &self.parameterEnhancers);
        for enhancer in &self.enhancers {
            enhancer(metadata, index);
        }
    }
}

impl<M> Clone for NativeParamDecorator<M> {
    fn clone(&self) -> Self {
        Self {
            factory: self.factory.clone(),
            enhancers: self.enhancers.clone(),
            parameterEnhancers: self.parameterEnhancers.clone(),
            externalEnhancers: self.externalEnhancers.clone(),
        }
    }
}
pub trait ParameterTarget {
    fn attachCustomParam(
        &mut self,
        index: usize,
        factory: &CustomParamFactory,
        parameterEnhancers: &[ParameterMetadataEnhancer],
    );
}

impl ParameterTarget for super::parameter_metadata::ParamsMetadata {
    fn attachCustomParam(
        &mut self,
        index: usize,
        factory: &CustomParamFactory,
        enhancers: &[ParameterMetadataEnhancer],
    ) {
        let parameter = self.entry(index).or_insert_with(|| ParamMetadata {
            index,
            kind: RouteParamtypes::Custom,
            data: None,
            metatype: None,
            pipes: Vec::new(),
            schema: None,
            factory: None,
        });
        parameter.kind = RouteParamtypes::Custom;
        parameter.factory = Some(factory.clone());
        for enhance in enhancers {
            enhance(parameter);
        }
    }
}
