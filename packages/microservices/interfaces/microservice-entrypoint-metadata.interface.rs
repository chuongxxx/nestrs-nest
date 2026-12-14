use crate::{PatternHandler, Transport};
use serde_json::Value;
#[derive(Debug, Clone)]
pub struct MicroserviceEntrypointMetadata {
    pub transportId: Option<Transport>,
    pub patterns: Vec<Value>,
    pub handler: PatternHandler,
    pub extras: serde_json::Map<String, Value>,
}
impl MicroserviceEntrypointMetadata {
    pub fn isEventHandler(&self) -> bool {
        self.handler == PatternHandler::EVENT
    }
    pub fn withExtras(mut self, extras: serde_json::Map<String, Value>) -> Self {
        self.extras.extend(extras);
        self
    }
    pub fn accepts(&self, transport: Transport) -> bool {
        self.transportId.is_none_or(|id| id == transport)
    }
}
