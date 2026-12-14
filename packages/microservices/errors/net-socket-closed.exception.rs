#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetSocketClosedException(String);
impl NetSocketClosedException {
    pub fn new() -> Self {
        Self("The net socket is closed.".into())
    }
}
impl std::fmt::Display for NetSocketClosedException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for NetSocketClosedException {}
impl From<NetSocketClosedException> for crate::RpcException {
    fn from(e: NetSocketClosedException) -> Self {
        Self::new(e.0)
    }
}
