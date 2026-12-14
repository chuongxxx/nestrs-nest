use super::RpcContext;
pub struct RedisContext<'a>(&'a RpcContext);
impl RpcContext {
    pub fn redis(&self) -> Option<RedisContext<'_>> {
        if self.transport != crate::Transport::REDIS {
            return None;
        }
        self.getArgByIndex::<String>(0)?;
        self.getArgByIndex::<crate::PacketMetadata>(1)?;
        Some(RedisContext(self))
    }
}
impl<'a> RedisContext<'a> {
    pub fn getChannel(&self) -> &'a String {
        self.0.getArgByIndex(0).unwrap()
    }
    pub fn getMetadata(&self) -> &'a crate::PacketMetadata {
        self.0.getArgByIndex(1).unwrap()
    }
}
impl<'a> std::ops::Deref for RedisContext<'a> {
    type Target = RpcContext;
    fn deref(&self) -> &Self::Target {
        self.0
    }
}
