use super::RpcContext;
pub struct NatsContext<'a>(&'a RpcContext);
impl RpcContext {
    pub fn nats(&self) -> Option<NatsContext<'_>> {
        if self.transport != crate::Transport::NATS {
            return None;
        }
        self.getArgByIndex::<String>(0)?;
        self.getArgByIndex::<Option<async_nats::HeaderMap>>(1)?;
        Some(NatsContext(self))
    }
}
impl<'a> NatsContext<'a> {
    pub fn getSubject(&self) -> &'a String {
        self.0.getArgByIndex(0).unwrap()
    }
    pub fn getHeaders(&self) -> &'a Option<async_nats::HeaderMap> {
        self.0.getArgByIndex(1).unwrap()
    }
    pub fn getMetadata(&self) -> &'a crate::PacketMetadata {
        &self.0.metadata
    }
}
impl<'a> std::ops::Deref for NatsContext<'a> {
    type Target = RpcContext;
    fn deref(&self) -> &Self::Target {
        self.0
    }
}
