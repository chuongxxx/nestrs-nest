use super::{ApplicationConfig, NativeWebSocketAdapter, NestApplicationContext, StreamFuture};
use nest_common::{
    WebSocketAdapter, WsMessageHandler,
    interfaces::{WsClientCallback, WsTransform},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

/// Adapt a Common driver that owns its own listener to the Core bootstrap lifecycle.
pub struct CommonWebSocketAdapter<S, C, O> {
    driver: Arc<dyn WebSocketAdapter<S, C, O>>,
    port: u16,
    options: Option<O>,
    server: Mutex<Option<Arc<S>>>,
    ready: Arc<AtomicBool>,
    handlers: Vec<WsMessageHandler>,
    transform: WsTransform,
    disconnected: WsClientCallback<C>,
    on_error: Arc<dyn Fn(String) + Send + Sync>,
}

impl<S, C, O> CommonWebSocketAdapter<S, C, O> {
    pub fn new(
        driver: Arc<dyn WebSocketAdapter<S, C, O>>,
        port: u16,
        options: Option<O>,
        handlers: Vec<WsMessageHandler>,
        transform: WsTransform,
        disconnected: WsClientCallback<C>,
        on_error: Arc<dyn Fn(String) + Send + Sync>,
    ) -> Self {
        Self {
            driver,
            port,
            options,
            server: Mutex::new(None),
            ready: Arc::new(AtomicBool::new(false)),
            handlers,
            transform,
            disconnected,
            on_error,
        }
    }
}
impl<S: Send + Sync + 'static, C: Send + Sync + 'static, O: Clone + Send + Sync + 'static>
    NativeWebSocketAdapter for CommonWebSocketAdapter<S, C, O>
{
    fn rejectClients(&self) -> Result<(), String> {
        self.ready.store(false, Ordering::Release);
        Ok(())
    }
    fn acceptClients(&self) -> Result<(), String> {
        self.ready.store(true, Ordering::Release);
        Ok(())
    }
    fn register(
        &self,
        _: NestApplicationContext,
        _: Arc<ApplicationConfig>,
        _: Arc<dyn crate::AbstractHttpAdapter>,
    ) -> StreamFuture {
        let result = (|| {
            let mut slot = self
                .server
                .lock()
                .map_err(|_| "socket server lock poisoned")?;
            if slot.is_some() {
                return Err("socket server already registered".into());
            }
            let server = self.driver.create(self.port, self.options.clone())?;
            // Retain a partially registered server for cleanup on bootstrap failure.
            *slot = Some(server.clone());
            drop(slot);
            let weak = Arc::downgrade(&self.driver);
            let ready = self.ready.clone();
            let (handlers, transform, disconnected, on_error) = (
                self.handlers.clone(),
                self.transform.clone(),
                self.disconnected.clone(),
                self.on_error.clone(),
            );
            self.driver.bindClientConnect(
                &server,
                Arc::new(move |client| {
                    let Some(driver) = weak.upgrade() else { return };
                    let close = || {
                        if let Err(error) = driver.closeClient(&client) {
                            on_error(error)
                        }
                    };
                    if !ready.load(Ordering::Acquire) {
                        close();
                        return;
                    }
                    if let Err(error) = driver
                        .bindClientDisconnect(&client, disconnected.clone())
                        .and_then(|_| {
                            driver.bindMessageHandlers(&client, handlers.clone(), transform.clone())
                        })
                    {
                        close();
                        on_error(error);
                    }
                }),
            )
        })();
        Box::pin(async move { result })
    }
    fn close(&self) -> StreamFuture {
        self.ready.store(false, Ordering::Release);
        let server = self.server.lock().unwrap_or_else(|e| e.into_inner()).take();
        match server {
            Some(server) => self.driver.close(server),
            None => Box::pin(async { Ok(()) }),
        }
    }
}
