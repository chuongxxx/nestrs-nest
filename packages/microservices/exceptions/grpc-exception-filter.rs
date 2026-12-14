use crate::{GrpcException, GrpcStatus, RpcException};
use serde_json::{Value, json};
pub struct GrpcExceptionFilter;
impl GrpcExceptionFilter {
    pub fn catch(exception: impl Into<GrpcException>) -> Value {
        exception.into().getError()
    }
    pub fn serializeRpcException(exception: &RpcException) -> Value {
        let error = exception.getError();
        let code = error
            .get("code")
            .filter(|v| v.is_number())
            .or_else(|| error.get("status").filter(|v| v.is_number()));
        let mut result = if code.is_some() {
            error.clone()
        } else {
            json!({})
        };
        result["code"] = code
            .cloned()
            .unwrap_or_else(|| json!(GrpcStatus::UNKNOWN as i32));
        result["message"] = json!(exception.initMessage());
        result
    }
    pub fn unknown() -> Value {
        json!({"code":GrpcStatus::UNKNOWN as i32,"message":"Internal server error"})
    }
}
