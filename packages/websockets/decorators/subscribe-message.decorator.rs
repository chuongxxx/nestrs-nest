use crate::{Gateway, WebsocketEntrypointMetadata};
impl Gateway {
    pub fn entrypoints(&self) -> Vec<WebsocketEntrypointMetadata> {
        self.handlers
            .keys()
            .map(|message| WebsocketEntrypointMetadata {
                port: self.port,
                message: message.clone(),
            })
            .collect()
    }
}
