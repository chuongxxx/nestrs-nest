pub fn Payload(
    index: usize,
    key: Option<String>,
    pipes: Vec<nest_common::contracts::pipe::PipeTransform>,
) -> nest_common::contracts::parameter_metadata::ParamMetadata {
    crate::createPipesRpcParamDecorator(crate::RpcParamtype::PAYLOAD, index, key, pipes)
}
