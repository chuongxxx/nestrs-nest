pub fn Ctx(index: usize) -> nest_common::contracts::parameter_metadata::ParamMetadata {
    crate::createRpcParamDecorator(crate::RpcParamtype::CONTEXT, index)
}
