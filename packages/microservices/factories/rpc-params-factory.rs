use nest_common::contracts::parameter_metadata::ParamMetadata;
pub struct RpcParamsFactory;
impl RpcParamsFactory {
    pub fn payload() -> ParamMetadata {
        let (kind, index) = crate::rpc_metadata_constants::DEFAULT_CALLBACK_METADATA[0];
        crate::createRpcParamDecorator(kind, index)
    }
    pub fn grpc() -> nest_common::contracts::parameter_metadata::ParamsMetadata {
        crate::rpc_metadata_constants::DEFAULT_GRPC_CALLBACK_METADATA
            .into_iter()
            .map(|(kind, index)| (index, crate::createRpcParamDecorator(kind, index)))
            .collect()
    }
}
