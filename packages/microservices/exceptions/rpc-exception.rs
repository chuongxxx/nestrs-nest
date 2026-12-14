use serde_json::Value;
use std::fmt;

#[derive(Clone, Debug)]
pub struct RpcException(Value, pub(super) Kind);
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Kind {
    Public,
    Internal,
    Retry,
}
impl RpcException {
    pub fn new(error: impl Into<Value>) -> Self {
        Self(error.into(), Kind::Public)
    }
    pub fn getError(&self) -> &Value {
        &self.0
    }
    pub fn intoError(self) -> Value {
        self.0
    }
    pub fn internal() -> Self {
        Self("Internal server error".into(), Kind::Internal)
    }
}
impl RpcException {
    pub fn initMessage(&self) -> &str {
        self.0
            .as_str()
            .or_else(|| self.0.get("message").and_then(Value::as_str))
            .unwrap_or("Rpc Exception")
    }
}
impl fmt::Display for RpcException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.initMessage())
    }
}
impl std::error::Error for RpcException {}
#[test]
fn exception_message_preserves_payload() {
    let obj = serde_json::json!({"message":"bad","detail":7});
    let error = RpcException::new(obj.clone());
    assert_eq!(error.to_string(), "bad");
    assert_eq!(error.getError(), &obj);
    assert_eq!(
        RpcException::new(serde_json::json!({"message":7})).to_string(),
        "Rpc Exception"
    );
}
