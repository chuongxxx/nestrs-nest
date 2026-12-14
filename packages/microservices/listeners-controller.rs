use crate::{ListenerMetadataExplorer, RpcException, Server, Transport};
use serde_json::Value;
use std::sync::Arc;
pub struct ListenersController;
impl ListenersController {
    pub fn registerPatternHandlers(
        app: &nest_core::NestApplicationContext,
        base: &Arc<Server>,
        transport: Transport,
    ) -> Result<Arc<Server>, String> {
        // Each listener owns its discovered handlers. Restarting it or sharing the
        // same Server across protocols must not append duplicate event callbacks.
        let scoped = base.forListener();
        ListenerMetadataExplorer::explore(app, &scoped, transport)?;
        Ok(Arc::new(scoped))
    }
}
pub trait IntoRpcReply {
    fn into_reply(self) -> Result<Value, RpcException>;
}
impl IntoRpcReply for Value {
    fn into_reply(self) -> Result<Value, RpcException> {
        Ok(self)
    }
}
impl IntoRpcReply for () {
    fn into_reply(self) -> Result<Value, RpcException> {
        Ok(Value::Null)
    }
}
impl<T: IntoRpcReply> IntoRpcReply for Result<T, RpcException> {
    fn into_reply(self) -> Result<Value, RpcException> {
        self?.into_reply()
    }
}
