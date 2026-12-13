use crate::{NativeParamDecorator, contracts::parameter_decorator::ParameterTarget};
pub fn assignCustomParameterMetadata<M: ParameterTarget>(
    metadata: &mut M,
    index: usize,
    decorator: &NativeParamDecorator<M>,
) {
    decorator.apply(metadata, index);
}

pub fn assignCustomParameterMetadataWithOptions(
    metadata: &mut crate::contracts::parameter_metadata::ParamsMetadata,
    index: usize,
    decorator: &NativeParamDecorator<crate::contracts::parameter_metadata::ParamsMetadata>,
    options: super::parameter_decorator_options::ParameterDecoratorOptions,
) {
    let param = crate::decorators::http::createRouteParamDecorator(
        crate::enums::route_paramtypes::RouteParamtypes::Custom,
        index,
        None,
    )
    .withOptions(options);
    metadata.insert(index, param.into());
    decorator.apply(metadata, index);
}
