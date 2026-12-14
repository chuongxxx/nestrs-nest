#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WebsocketEntrypointMetadata {
    pub port: u16,
    pub message: String,
}
