use crate::interfaces::ApplicationFuture;
pub trait ITransportServer<C>: Send + Sync {
    fn listen(&self, context: C) -> ApplicationFuture<'static, ()> {
        self.start(context)
    }
    fn listenWithCallback(
        &self,
        context: C,
        done: impl FnOnce(&Result<(), String>) + Send + 'static,
    ) -> ApplicationFuture<'static, ()>
    where
        Self: Sized,
    {
        let pending = self.listen(context);
        Box::pin(async move {
            let result = pending.await;
            done(&result);
            result
        })
    }
    fn close(&self) -> ApplicationFuture<'static, ()> {
        self.stop()
    }
    fn start(&self, context: C) -> ApplicationFuture<'static, ()>;
    fn stop(&self) -> ApplicationFuture<'static, ()>;
}
