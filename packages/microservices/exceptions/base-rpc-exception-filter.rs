use super::{RpcException, isInternalErrorReply};
use serde_json::{Value, json};
pub struct BaseRpcExceptionFilter;
impl BaseRpcExceptionFilter {
    pub fn catch(exception: RpcException) -> Value {
        if isInternalErrorReply(&exception) {
            return Self::handleUnknownError();
        }
        let message = exception.intoError();
        if message.is_object() || message.is_array() {
            message
        } else {
            json!({"status":"error","message":message})
        }
    }
    pub fn handleUnknownError() -> Value {
        json!({"status":"error","message":"Internal server error"})
    }
}
