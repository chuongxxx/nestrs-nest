use crate::{RequestContextHost, RpcContext};
use serde_json::Value;
pub trait RequestContext {
    fn getData(&self) -> &Value;
    fn getPattern(&self) -> &Value;
    fn getContext(&self) -> &RpcContext;
}
impl RequestContext for RequestContextHost {
    fn getData(&self) -> &Value {
        &self.data
    }
    fn getPattern(&self) -> &Value {
        &self.pattern
    }
    fn getContext(&self) -> &RpcContext {
        &self.context
    }
}
