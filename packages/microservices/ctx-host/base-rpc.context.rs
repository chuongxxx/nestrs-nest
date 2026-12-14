use crate::{PacketMetadata, Transport};
use std::net::SocketAddr;

#[derive(Clone, Debug)]
pub struct RpcContext {
    pub transport: Transport,
    pub pattern: String,
    pub metadata: PacketMetadata,
    pub peer: Option<SocketAddr>,
    pub args: BaseRpcContext,
}
impl RpcContext {
    pub fn getPattern(&self) -> &str {
        &self.pattern
    }
    pub fn getMetadata(&self) -> &PacketMetadata {
        &self.metadata
    }
    pub fn getPeer(&self) -> Option<SocketAddr> {
        self.peer
    }
}

use nest_core::injector::instance_wrapper::Instance;
use std::sync::Arc;
#[derive(Clone, Default)]
pub struct BaseRpcContext(Arc<[Instance]>);
impl std::fmt::Debug for BaseRpcContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseRpcContext")
            .field("arity", &self.0.len())
            .finish()
    }
}
impl BaseRpcContext {
    pub fn new(args: Vec<Instance>) -> Self {
        Self(args.into())
    }
    pub fn getArgs(&self) -> &[Instance] {
        &self.0
    }
    pub fn getArgByIndex<T: 'static>(&self, index: usize) -> Option<&T> {
        self.0.get(index)?.downcast_ref()
    }
}
impl std::ops::Deref for RpcContext {
    type Target = BaseRpcContext;
    fn deref(&self) -> &Self::Target {
        &self.args
    }
}
