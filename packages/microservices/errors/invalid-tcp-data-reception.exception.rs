#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidTcpDataReceptionException(String);
impl InvalidTcpDataReceptionException {
    pub fn new(err: impl std::fmt::Display) -> Self {
        Self(if err.to_string().contains("Corrupted length value") {
            "Corrupted length value of the received data supplied in a packet".into()
        } else {
            "The invalid received message from tcp server".into()
        })
    }
}
impl std::fmt::Display for InvalidTcpDataReceptionException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for InvalidTcpDataReceptionException {}
impl From<InvalidTcpDataReceptionException> for crate::RpcException {
    fn from(e: InvalidTcpDataReceptionException) -> Self {
        Self::new(e.0)
    }
}
