use super::{RpcException, rpc_exception::Kind};
#[derive(Debug, Clone)]
pub struct KafkaRetriableException(RpcException);
impl KafkaRetriableException {
    pub fn new(error: impl Into<serde_json::Value>) -> Self {
        let mut err = RpcException::new(error);
        err.1 = Kind::Retry;
        Self(err)
    }
}
impl From<KafkaRetriableException> for RpcException {
    fn from(error: KafkaRetriableException) -> Self {
        error.0
    }
}
impl RpcException {
    pub fn isRetriable(&self) -> bool {
        self.1 == Kind::Retry
    }
}
