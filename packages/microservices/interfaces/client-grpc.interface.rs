use tonic::transport::{Channel, Error};
pub trait ClientGrpc {
    fn getService<S>(
        &self,
        make: impl FnOnce(Channel) -> S,
    ) -> impl std::future::Future<Output = Result<S, Error>>;
    fn getClientByServiceName(&self) -> impl std::future::Future<Output = Result<Channel, Error>>;
}
impl ClientGrpc for crate::ClientGrpc {
    async fn getService<S>(&self, make: impl FnOnce(Channel) -> S) -> Result<S, Error> {
        self.getService(make).await
    }
    async fn getClientByServiceName(&self) -> Result<Channel, Error> {
        self.connect().await
    }
}
