//! Core lifecycle contract for separately linked native transports. No fake broker or socket engine.
use crate::{ApplicationConfig, NestApplicationContext, adapters::StreamFuture};
use std::sync::{Arc, Mutex};
#[path = "common-websocket-adapter.rs"]
mod common_websocket_adapter;
pub use common_websocket_adapter::CommonWebSocketAdapter;

/// Driver must own all protocol resources, and stop must tolerate partial starts
/// and cancellation. A stopped driver may be started again. Callbacks must not
/// recursively start/close the owning application.
pub trait NativeTransport: std::any::Any + Send + Sync + 'static {
    fn start(&self, context: NestApplicationContext) -> StreamFuture;
    fn stop(&self) -> StreamFuture;
    /// Register protocol handler metadata without opening network resources.
    /// Legacy drivers that register as part of start may keep this default.
    fn registerListeners(
        &self,
        _context: &NestApplicationContext,
        _config: Arc<ApplicationConfig>,
    ) -> Result<(), String> {
        Ok(())
    }
    /// Hybrid configuration is explicit: DI context is shared even when global
    /// application configuration is not. Drivers should use the supplied config
    /// (or context.applicationConfig()), not the underlying container's HTTP config.
    fn startWithConfig(
        &self,
        context: NestApplicationContext,
        config: Arc<ApplicationConfig>,
    ) -> StreamFuture {
        self.start(context.withApplicationConfig(config))
    }
}
/// Integration boundary for the separately linked WebSocket platform. Core
/// coordinates registration and readiness, but the driver owns protocol/gateways.
pub trait NativeWebSocketAdapter: Send + Sync + 'static {
    fn rejectClients(&self) -> Result<(), String>;
    fn register(
        &self,
        context: NestApplicationContext,
        config: Arc<ApplicationConfig>,
        http: Arc<dyn crate::AbstractHttpAdapter>,
    ) -> StreamFuture;
    fn acceptClients(&self) -> Result<(), String>;
    /// Stop accepting clients and release gateway resources, even after partial registration.
    fn close(&self) -> StreamFuture;
}
pub use nest_common::interfaces::NestHybridApplicationOptions as HybridApplicationOptions;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportState {
    Registered,
    Starting,
    Running,
    Stopping,
    Failed,
}
#[derive(Clone)]
pub struct ConnectedTransport {
    pub name: String,
    pub driver: Arc<dyn NativeTransport>,
    pub state: TransportState,
    pub config: Arc<ApplicationConfig>,
    pub options: HybridApplicationOptions,
    pub listenersRegistered: bool,
}
/// Controls one hybrid service. Its HTTP owner retains the DI lifecycle.
#[derive(Clone)]
pub struct ConnectedMicroservice {
    registry: Arc<TransportRegistry>,
    context: NestApplicationContext,
    index: usize,
}
impl ConnectedMicroservice {
    pub fn registration(&self) -> ConnectedTransport {
        // Entries are append-only, including during shutdown.
        self.registry.state.lock().unwrap().entries[self.index].clone()
    }
    pub fn getApplicationContext(&self) -> &NestApplicationContext { &self.context }
    pub fn getTransportServer(&self) -> Arc<dyn NativeTransport> {
        self.registration().driver
    }
    pub async fn listen(&self) -> Result<(), String> {
        self.context.assertNotInPreviewMode("listen")?;
        let _gate = self.registry.gate.lock().await;
        self.context.assertOpen()?;
        let entry = {
            let state = self.registry.state.lock().unwrap();
            if state.closing { return Err("transport registry is closing".into()); }
            state.entries[self.index].clone()
        };
        self.registry.startOne(self.index, entry, self.context.clone()).await
    }
    pub async fn close(&self) -> Result<(), String> {
        let _gate = self.registry.gate.lock().await;
        let entry = {
            let state = self.registry.state.lock().unwrap();
            if state.closed { return state.closeError.clone().map_or(Ok(()), Err); }
            state.entries[self.index].clone()
        };
        self.registry.stopOne(self.index, &entry.driver).await
    }
}
#[derive(Default)]
struct RegistryState {
    entries: Vec<ConnectedTransport>,
    stopped: std::collections::HashSet<usize>,
    pending: Vec<(String, Arc<dyn NativeTransport>)>,
    closing: bool,
    closed: bool,
    closeError: Option<String>,
}
#[derive(Default)]
pub(crate) struct TransportRegistry {
    subscribers: Mutex<Vec<(String, nest_common::interfaces::TransportEventCallback)>>,
    state: Mutex<RegistryState>,
    gate: tokio::sync::Mutex<()>,
    pendingChanged: tokio::sync::Notify,
    shutdown: tokio::sync::Notify,
}
impl TransportRegistry {
    pub fn register(
        self: &Arc<Self>,
        name: String,
        driver: Arc<dyn NativeTransport>,
        context: &NestApplicationContext,
        options: HybridApplicationOptions,
    ) -> Result<ConnectedMicroservice, String> {
        if name.trim().is_empty() {
            return Err("transport name cannot be empty".into());
        }
        let mut state = self.state.lock().unwrap();
        if state.closing {
            return Err("transport registry is closing".into());
        }
        if state
            .entries
            .iter()
            .any(|e| e.name == name || Arc::ptr_eq(&e.driver, &driver))
            || state
                .pending
                .iter()
                .any(|(n, d)| n == &name || Arc::ptr_eq(d, &driver))
        {
            return Err("transport already registered".into());
        }
        state.pending.push((name.clone(), driver.clone()));
        drop(state);
        let config = if options.inheritAppConfig {
            context.applicationConfig()
        } else {
            Arc::new(ApplicationConfig::default())
        };
        let registered = !options.deferInitialization;
        let result = if registered {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                driver.registerListeners(
                    &context.clone().withApplicationConfig(config.clone()),
                    config.clone(),
                )
            }))
            .map_err(|_| "transport listener registration panicked".to_owned())
            .and_then(|value| value)
        } else {
            Ok(())
        };
        let mut state = self.state.lock().unwrap();
        state.pending.retain(|(n, _)| n != &name);
        let closing = state.closing;
        let index = state.entries.len();
        let service_context = context.clone().withApplicationConfig(config.clone());
        if result.is_ok() {
            // A registration racing shutdown still belongs to the registry so
            // closeAll can dispose it. Do not publish success to its caller.
            state.entries.push(ConnectedTransport {
                name,
                driver,
                state: TransportState::Registered,
                config,
                options,
                listenersRegistered: registered,
            });
        }
        drop(state);
        self.pendingChanged.notify_one();
        result?;
        if closing {
            return Err("transport registry is closing".into());
        }
        Ok(ConnectedMicroservice { registry: self.clone(), context: service_context, index })
    }
    pub fn entries(&self) -> Vec<ConnectedTransport> {
        self.state.lock().unwrap().entries.clone()
    }
    pub fn services(self: &Arc<Self>, context: &NestApplicationContext) -> Vec<ConnectedMicroservice> {
        self.entries().into_iter().enumerate().map(|(index, entry)| ConnectedMicroservice {
            registry: self.clone(),
            context: context.clone().withApplicationConfig(entry.config),
            index,
        }).collect()
    }
    fn set(&self, index: usize, value: TransportState) {
        self.state.lock().unwrap().entries[index].state = value;
        let status = match value {
            TransportState::Registered => "registered",
            TransportState::Starting => "starting",
            TransportState::Running => "running",
            TransportState::Stopping => "stopping",
            TransportState::Failed => "failed",
        };
        let subscribers = self.subscribers.lock().unwrap().clone();
        for (event, callback) in subscribers {
            if (event == "status" || event == status)
                && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(status))).is_err()
            {
                eprintln!("transport event callback panicked for {status}");
            }
        }
    }
    async fn stopOne(&self, index: usize, driver: &Arc<dyn NativeTransport>) -> Result<(), String> {
        if self.state.lock().unwrap().stopped.contains(&index) { return Ok(()); }
        self.set(index, TransportState::Stopping);
        let result = crate::helpers::rethrow::invoke_callback(|| driver.stop())
            .await
            .and_then(|v| v);
        if result.is_ok() {
            self.state.lock().unwrap().stopped.insert(index);
        }
        self.set(
            index,
            if result.is_ok() {
                TransportState::Registered
            } else {
                TransportState::Failed
            },
        );
        result
    }
    fn prepareOne(
        &self,
        index: usize,
        entry: &ConnectedTransport,
        context: &NestApplicationContext,
    ) -> Result<(), String> {
        if !entry.listenersRegistered {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                entry.driver.registerListeners(
                    &context.clone().withApplicationConfig(entry.config.clone()),
                    entry.config.clone(),
                )
            }))
            .map_err(|_| "transport listener registration panicked".to_owned())??;
            self.state.lock().unwrap().entries[index].listenersRegistered = true;
        }
        Ok(())
    }
    /// Standalone apps register their protocol listeners before their lifecycle
    /// hooks; connected applications defer hooks to their HTTP owner.
    async fn prepareAll(&self, context: &NestApplicationContext) -> Result<(), String> {
        let _gate = self.gate.lock().await;
        context.assertOpen()?;
        let entries = {
            let state = self.state.lock().unwrap();
            if state.closing {
                return Err("transport registry is closing".into());
            }
            state.entries.clone()
        };
        for (index, entry) in entries.iter().enumerate() {
            self.prepareOne(index, entry, context)
                .map_err(|e| format!("transport {}: {e}", entry.name))?;
        }
        Ok(())
    }
    async fn startOne(
        &self,
        i: usize,
        entry: ConnectedTransport,
        context: NestApplicationContext,
    ) -> Result<(), String> {
        if entry.state == TransportState::Running {
            return Ok(());
        }
        let result = async {
            if entry.state != TransportState::Registered {
                self.stopOne(i, &entry.driver).await?;
            }
            self.state.lock().unwrap().stopped.remove(&i);
            self.prepareOne(i, &entry, &context)?;
            self.set(i, TransportState::Starting);
            crate::helpers::rethrow::invoke_callback(|| {
                entry.driver.startWithConfig(
                    context.withApplicationConfig(entry.config.clone()),
                    entry.config.clone(),
                )
            })
            .await??;
            self.set(i, TransportState::Running);
            Ok::<(), String>(())
        }
        .await;
        if let Err(error) = result {
            let _ = self.stopOne(i, &entry.driver).await;
            return Err(format!("transport {}: {error}", entry.name));
        }
        Ok(())
    }
    pub async fn startAll(&self, context: NestApplicationContext) -> Result<(), String> {
        self.startAllReporting(context, None).await
    }
    pub(crate) async fn startAllReporting(
        &self,
        context: NestApplicationContext,
        mut failure: Option<tokio::sync::oneshot::Sender<String>>,
    ) -> Result<(), String> {
        use futures_util::stream::{FuturesUnordered, StreamExt};
        let _gate = self.gate.lock().await;
        let shutdown = self.shutdown.notified();
        tokio::pin!(shutdown);
        let entries = {
            let state = self.state.lock().unwrap();
            if state.closing {
                return Err("transport registry is closing".into());
            }
            state.entries.clone()
        };
        context.assertOpen()?;
        let mut pending: FuturesUnordered<_> = entries.into_iter().enumerate()
            .map(|(i, entry)| self.startOne(i, entry, context.clone())).collect();
        let mut first = None;
        while !pending.is_empty() {
            let result = tokio::select! {
                _ = &mut shutdown => return Err("transport registry is closing".into()),
                result = pending.next() => result,
            };
            if let Some(Err(error)) = result && first.is_none() {
                if let Some(sender) = failure.take() {
                    let _ = sender.send(error.clone());
                }
                first = Some(error);
            }
        }
        first.map_or(Ok(()), Err)
    }
    pub async fn closeAll(&self) -> Result<(), String> {
        self.state.lock().unwrap().closing = true;
        self.shutdown.notify_waiters();
        let _gate = self.gate.lock().await;
        if self.state.lock().unwrap().closed {
            return self
                .state
                .lock()
                .unwrap()
                .closeError
                .clone()
                .map_or(Ok(()), Err);
        }
        // Registration is synchronous but may execute on another thread. Wait
        // for admitted registrations before taking the final shutdown snapshot.
        loop {
            let notified = self.pendingChanged.notified();
            if self.state.lock().unwrap().pending.is_empty() {
                break;
            }
            notified.await;
        }
        let entries = self.entries();
        let stops = entries.iter().enumerate().map(|(i, entry)| async move {
            self.stopOne(i, &entry.driver).await.map_err(|error| format!("transport {}: {error}", entry.name))
        });
        let first_error = futures_util::future::join_all(stops).await.into_iter().find_map(Result::err);
        let mut state = self.state.lock().unwrap();
        state.closeError = first_error;
        state.closed = true;
        state.closeError.clone().map_or(Ok(()), Err)
    }
}
/// Standalone microservice application: DI/lifecycle is shared with HTTP Core;
/// the driver owns the actual broker/protocol and native handler registration.
#[derive(Clone)]
pub struct NativeMicroservice {
    context: NestApplicationContext,
    transports: Arc<TransportRegistry>,
    driver: Arc<dyn NativeTransport>,
}
impl NativeMicroservice {
    pub fn fromApplicationContext(
        context: NestApplicationContext,
        driver: Arc<dyn NativeTransport>,
    ) -> Result<Self, String> {
        Self::new(context, driver)
    }
    pub(crate) fn new(
        context: NestApplicationContext,
        driver: Arc<dyn NativeTransport>,
    ) -> Result<Self, String> {
        let transports = Arc::new(TransportRegistry::default());
        transports.register(
            "microservice".into(),
            driver.clone(),
            &context,
            HybridApplicationOptions {
                inheritAppConfig: true,
                deferInitialization: true,
            },
        )?;
        Ok(Self {
            context,
            transports,
            driver,
        })
    }
    pub fn getTransportServer(&self) -> Arc<dyn NativeTransport> {
        self.driver.clone()
    }
    pub fn on(&self, event: &str, callback: nest_common::interfaces::TransportEventCallback) -> Result<(), String> {
        if !matches!(event, "status" | "registered" | "starting" | "running" | "stopping" | "failed") {
            return Err(format!("unsupported transport event {event}"));
        }
        self.transports.subscribers.lock().unwrap().push((event.to_owned(), callback));
        Ok(())
    }
    pub fn unwrap(&self) -> nest_common::Instance {
        self.driver.clone()
    }
    pub fn getApplicationContext(&self) -> &NestApplicationContext {
        &self.context
    }
    pub async fn listen(&self) -> Result<(), String> {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let app = self.clone();
            return runtime
                .spawn(async move { app.listen_inner().await })
                .await
                .map_err(|e| format!("microservice startup task failed: {e}"))?;
        }
        self.listen_inner().await
    }
    async fn listen_inner(&self) -> Result<(), String> {
        self.context.assertNotInPreviewMode("listen")?;
        self.transports.prepareAll(&self.context).await?;
        self.context.init().await?;
        self.transports.startAll(self.context.clone()).await
    }
    pub async fn close(&self) -> Result<(), String> {
        self.closeWithSignal(None).await
    }
    pub async fn closeWithSignal(&self, signal: Option<String>) -> Result<(), String> {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let app = self.clone();
            return runtime
                .spawn(async move { app.close_inner(signal).await })
                .await
                .map_err(|e| format!("microservice shutdown task failed: {e}"))?;
        }
        self.close_inner(signal).await
    }
    async fn close_inner(&self, signal: Option<String>) -> Result<(), String> {
        let transport = self.transports.closeAll().await;
        let lifecycle = self.context.close(signal).await;
        transport.and(lifecycle)
    }
}
