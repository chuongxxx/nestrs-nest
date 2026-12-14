use crate::RpcParamtype;
pub const DEFAULT_CALLBACK_METADATA: [(RpcParamtype, usize); 1] = [(RpcParamtype::PAYLOAD, 0)];
pub const DEFAULT_GRPC_CALLBACK_METADATA: [(RpcParamtype, usize); 3] = [
    DEFAULT_CALLBACK_METADATA[0],
    (RpcParamtype::CONTEXT, 1),
    (RpcParamtype::GRPC_CALL, 2),
];
