use crate::RpcContext;
use serde_json::Value;
#[derive(Clone, Debug)]
pub struct RequestContextHost {
    pub pattern: Value,
    pub data: Value,
    pub context: RpcContext,
}
impl RequestContextHost {
    pub fn create(pattern: Value, data: Value, context: RpcContext) -> Self {
        Self {
            pattern,
            data,
            context,
        }
    }
    pub fn getData(&self) -> &Value {
        &self.data
    }
    pub fn getPattern(&self) -> &Value {
        &self.pattern
    }
    pub fn getContext(&self) -> &RpcContext {
        &self.context
    }
}
