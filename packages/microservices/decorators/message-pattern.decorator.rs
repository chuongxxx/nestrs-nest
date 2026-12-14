use crate::{MicroserviceEntrypointMetadata, PatternHandler, Transport};
use serde_json::{Value, json};
pub fn MessagePattern(
    pattern: impl Into<Value>,
    transport: Option<Transport>,
) -> MicroserviceEntrypointMetadata {
    let patterns = match pattern.into() {
        Value::Array(entries) => entries,
        v => vec![v],
    };
    MicroserviceEntrypointMetadata {
        transportId: transport,
        patterns,
        handler: PatternHandler::MESSAGE,
        extras: Default::default(),
    }
}
#[derive(Clone, Copy, Debug, serde::Serialize)]
#[allow(non_camel_case_types)]
pub enum GrpcMethodStreamingType {
    #[serde(rename = "no_stream")]
    NO_STREAMING,
    #[serde(rename = "rx_stream")]
    RX_STREAMING,
    #[serde(rename = "pt_stream")]
    PT_STREAMING,
}
pub fn createGrpcMethodMetadata(
    controller: &str,
    key: &str,
    service: Option<&str>,
    method: Option<&str>,
    streaming: GrpcMethodStreamingType,
) -> Value {
    let mut chars = key.chars();
    let default = chars
        .next()
        .map(|c| c.to_uppercase().to_string() + chars.as_str())
        .unwrap_or_default();
    let service = service.filter(|v| !v.is_empty());
    let rpc = service
        .and(method)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default);
    json!({"service":service.unwrap_or(controller),"rpc":rpc,"streaming":streaming})
}
