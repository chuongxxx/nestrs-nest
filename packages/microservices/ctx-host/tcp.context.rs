pub use super::RpcContext;
pub type TcpContext = RpcContext;
impl RpcContext {
    pub fn tcp(&self) -> Option<&TcpContext> {
        (self.transport == crate::Transport::TCP).then_some(self)
    }
    pub fn getSocketRef(&self) -> Option<&std::net::SocketAddr> {
        self.getArgByIndex(0)
    }
}
