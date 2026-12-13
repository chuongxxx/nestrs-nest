use serde_json::Value;
use std::fmt;

#[derive(Clone, Debug)]
pub struct WsException(Value);
impl WsException {
    pub fn new(error: impl Into<Value>) -> Self {
        Self(error.into())
    }
    pub fn getError(&self) -> &Value {
        &self.0
    }
    pub fn internal() -> Self {
        Self::new("Internal server error")
    }
}
impl WsException {
    pub fn initMessage(&self) -> &str {
        self.0
            .as_str()
            .or_else(|| self.0.get("message").and_then(Value::as_str))
            .unwrap_or("Ws Exception")
    }
}
impl fmt::Display for WsException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.initMessage())
    }
}
impl std::error::Error for WsException {}
#[test]
fn exception_message_preserves_payload() {
    let obj = serde_json::json!({"message":"bad","detail":7});
    let error = WsException::new(obj.clone());
    assert_eq!(error.to_string(), "bad");
    assert_eq!(error.getError(), &obj);
    assert_eq!(
        WsException::new(serde_json::json!({"message":7})).to_string(),
        "Ws Exception"
    );
}
