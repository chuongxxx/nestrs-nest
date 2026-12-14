use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
pub trait CustomTransportStrategy: NativeTransport {
    fn transportId(&self) -> std::any::TypeId {
        std::any::TypeId::of::<Self>()
    }
    fn listen(&self, app: NestApplicationContext) -> StreamFuture {
        self.start(app)
    }
    fn close(&self) -> StreamFuture {
        self.stop()
    }
}
impl<T: NativeTransport> CustomTransportStrategy for T {}
