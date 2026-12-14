use crate::{Gateway, GatewayMetadata};
pub use nest_macros::WebSocketGateway;
pub fn createGateway<T>(
    namespace: impl Into<String>,
    port: impl ToString,
) -> Result<Gateway, String> {
    let metadata = GatewayMetadata::new(namespace, port, std::any::type_name::<T>())
        .map_err(|err| err.to_string())?;
    Ok(Gateway::fromMetadata(metadata))
}
