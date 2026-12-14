use super::RpcContext;
pub struct RmqContext<'a>(&'a RpcContext);
impl RpcContext {
    pub fn rmq(&self) -> Option<RmqContext<'_>> {
        if self.transport != crate::Transport::RMQ {
            return None;
        }
        self.getArgByIndex::<amqprs::channel::ConsumerMessage>(0)?;
        self.getArgByIndex::<amqprs::channel::Channel>(1)?;
        self.getArgByIndex::<String>(2)?;
        Some(RmqContext(self))
    }
}
impl<'a> RmqContext<'a> {
    pub fn getMessage(&self) -> &'a amqprs::channel::ConsumerMessage {
        self.0.getArgByIndex(0).unwrap()
    }
    pub fn getChannelRef(&self) -> &'a amqprs::channel::Channel {
        self.0.getArgByIndex(1).unwrap()
    }
    pub fn getPattern(&self) -> &'a String {
        self.0.getArgByIndex(2).unwrap()
    }
    pub fn getMetadata(&self) -> &'a crate::PacketMetadata {
        &self.0.metadata
    }
}
impl<'a> std::ops::Deref for RmqContext<'a> {
    type Target = RpcContext;
    fn deref(&self) -> &Self::Target {
        self.0
    }
}
