use super::{ApplicationFuture, INestApplicationContext};
pub type TransportEventCallback = std::sync::Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum TransportEventKey {
    Name(String),
    Number(i64),
    Symbol(std::any::TypeId),
}
impl From<&str> for TransportEventKey {
    fn from(name: &str) -> Self {
        Self::Name(name.into())
    }
}
impl From<i64> for TransportEventKey {
    fn from(id: i64) -> Self {
        Self::Number(id)
    }
}
impl TransportEventKey {
    pub fn symbol<T: 'static>() -> Self {
        Self::Symbol(std::any::TypeId::of::<T>())
    }
}
pub type TransportPayloadCallback = std::sync::Arc<dyn Fn(crate::Instance) + Send + Sync>;

pub trait INestMicroservice: Send + Sync {
    type Context: INestApplicationContext;
    type Transport: ?Sized + Send + Sync;
    type SocketAdapter: ?Sized + Send + Sync;
    fn on(&self, event: &str, callback: TransportEventCallback) -> Result<(), String>;
    fn status(&self, callback: TransportEventCallback) -> Result<(), String> {
        self.on("status", callback)
    }
    fn unwrapAs<T: Send + Sync + 'static>(&self) -> Result<std::sync::Arc<T>, String>
    where
        Self: Sized,
    {
        self.unwrap().downcast().map_err(|_| {
            format!(
                "unexpected transport type, expected {}",
                std::any::type_name::<T>()
            )
        })
    }
    fn getTransportServer(&self) -> std::sync::Arc<Self::Transport>;
    fn unwrap(&self) -> crate::Instance;
    fn useWebSocketAdapter(&self, adapter: std::sync::Arc<Self::SocketAdapter>) -> &Self;
    fn useGlobalFilters(
        &self,
        filters: Vec<crate::contracts::external_filter::ExternalFilterMetadata>,
    ) -> Result<&Self, String>;
    fn useGlobalGuards(&self, guards: Vec<crate::contracts::guard::Guard>)
    -> Result<&Self, String>;
    fn useGlobalPipes(
        &self,
        pipes: Vec<crate::contracts::pipe::PipeTransform>,
    ) -> Result<&Self, String>;
    fn useGlobalInterceptors(
        &self,
        interceptors: Vec<crate::contracts::interceptor::NestInterceptor>,
    ) -> Result<&Self, String>;
    fn registerPreRequestHook(&self, hooks: Vec<crate::PreRequestHook>) -> &Self;
    fn getApplicationContext(&self) -> &Self::Context;
    fn listen(&self) -> ApplicationFuture<'_, ()>;
    fn close(&self) -> ApplicationFuture<'_, ()>;
}
