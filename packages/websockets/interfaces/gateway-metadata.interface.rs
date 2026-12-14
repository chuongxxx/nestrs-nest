use crate::errors::InvalidSocketPortException;
#[derive(Clone, Debug)]
pub struct GatewayMetadata {
    pub namespace: String,
    pub port: u16,
}
impl GatewayMetadata {
    pub fn new(
        namespace: impl Into<String>,
        port: impl ToString,
        host: &str,
    ) -> Result<Self, InvalidSocketPortException> {
        let port = port.to_string();
        let parsed = port.parse().map_err(|_| InvalidSocketPortException {
            port,
            gateway: host.into(),
        })?;
        Ok(Self {
            namespace: namespace.into(),
            port: parsed,
        })
    }
}
