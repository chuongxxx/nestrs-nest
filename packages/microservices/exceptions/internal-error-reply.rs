use super::{RpcException, rpc_exception::Kind};
pub fn isInternalErrorReply(error: &RpcException) -> bool {
    error.1 == Kind::Internal
}
pub fn markInternalErrorReply() -> RpcException {
    RpcException::internal()
}
