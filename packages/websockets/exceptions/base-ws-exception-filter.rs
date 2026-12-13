use crate::{WsException, WsResponse};
use serde_json::{Value, json};

pub struct BaseWsExceptionFilter {
    pub includeCause: bool,
}
impl Default for BaseWsExceptionFilter {
    fn default() -> Self {
        Self { includeCause: true }
    }
}
impl BaseWsExceptionFilter {
    pub async fn catch(
        &self,
        client: &crate::GatewayClient,
        error: &WsException,
        cause: Option<(&str, &Value)>,
    ) -> Result<(), WsException> {
        self.catchWithCause(
            client,
            error,
            cause,
            |pattern, data| json!({"pattern":pattern,"data":data}),
        )
        .await
    }
    pub async fn catchWithCause(
        &self,
        client: &crate::GatewayClient,
        error: &WsException,
        cause: Option<(&str, &Value)>,
        factory: impl FnOnce(&str, &Value) -> Value,
    ) -> Result<(), WsException> {
        let reply = self.handleErrorWithCause(error, cause, factory);
        let retry = self.includeCause
            && cause.is_some()
            && !matches!(error.getError(), Value::Object(_) | Value::Array(_));
        match client.emit(reply.event, reply.data).await {
            Err(_) if retry => {
                let fallback = self.handleError(error, None);
                client.emit(fallback.event, fallback.data).await
            }
            result => result,
        }
    }
    pub fn handleError(&self, error: &WsException, cause: Option<(&str, &Value)>) -> WsResponse {
        self.handleErrorWithCause(
            error,
            cause,
            |pattern, data| json!({"pattern":pattern,"data":data}),
        )
    }
    pub fn handleErrorWithCause(
        &self,
        error: &WsException,
        cause: Option<(&str, &Value)>,
        factory: impl FnOnce(&str, &Value) -> Value,
    ) -> WsResponse {
        let value = error.getError();
        let data = if value.is_object() || value.is_array() {
            value.clone()
        } else if let Some((pattern, data)) = cause.filter(|_| self.includeCause) {
            json!({ "status": "error", "message": value, "cause":factory(pattern,data) })
        } else {
            json!({ "status": "error", "message": value })
        };
        WsResponse {
            event: "exception".into(),
            data,
        }
    }
}
