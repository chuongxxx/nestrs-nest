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
    fn onTransportPayload(
        &self,
        _key: nest_common::interfaces::TransportEventKey,
        _callback: nest_common::interfaces::TransportPayloadCallback,
    ) -> bool {
        false
    }
    fn onTransportEvent(
        &self,
        _event: &str,
        _callback: nest_common::interfaces::TransportEventCallback,
    ) -> bool {
        false
    }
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
    pub fn getApplicationContext(&self) -> &NestApplicationContext {
        &self.context
    }
    pub fn getTransportServer(&self) -> Arc<dyn NativeTransport> {
        self.registration().driver
    }
    pub async fn listen(&self) -> Result<(), String> {
        self.context.assertNotInPreviewMode("listen")?;
        let _gate = self.registry.gate.lock().await;
        self.context.assertOpen()?;
        let entry = {
            let state = self.registry.state.lock().unwrap();
            if state.closing {
                return Err("transport registry is closing".into());
            }
            state.entries[self.index].clone()
        };
        self.registry
            .startOne(self.index, entry, self.context.clone())
            .await
    }
    pub async fn close(&self) -> Result<(), String> {
        let _gate = self.registry.gate.lock().await;
        let entry = {
            let state = self.registry.state.lock().unwrap();
            if state.closed {
                return state.closeError.clone().map_or(Ok(()), Err);
            }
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
        Ok(ConnectedMicroservice {
            registry: self.clone(),
            context: service_context,
            index,
        })
    }
    pub fn entries(&self) -> Vec<ConnectedTransport> {
        self.state.lock().unwrap().entries.clone()
    }
    pub fn services(
        self: &Arc<Self>,
        context: &NestApplicationContext,
    ) -> Vec<ConnectedMicroservice> {
        self.entries()
            .into_iter()
            .enumerate()
            .map(|(index, entry)| ConnectedMicroservice {
                registry: self.clone(),
                context: context.clone().withApplicationConfig(entry.config),
                index,
            })
            .collect()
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
                && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| callback(status)))
                    .is_err()
            {
                eprintln!("transport event callback panicked for {status}");
            }
        }
    }
    async fn stopOne(&self, index: usize, driver: &Arc<dyn NativeTransport>) -> Result<(), String> {
        if self.state.lock().unwrap().stopped.contains(&index) {
            return Ok(());
        }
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
        let mut pending: FuturesUnordered<_> = entries
            .into_iter()
            .enumerate()
            .map(|(i, entry)| self.startOne(i, entry, context.clone()))
            .collect();
        let mut first = None;
        while !pending.is_empty() {
            let result = tokio::select! {
                _ = &mut shutdown => return Err("transport registry is closing".into()),
                result = pending.next() => result,
            };
            if let Some(Err(error)) = result
                && first.is_none()
            {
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
            self.stopOne(i, &entry.driver)
                .await
                .map_err(|error| format!("transport {}: {error}", entry.name))
        });
        let first_error = futures_util::future::join_all(stops)
            .await
            .into_iter()
            .find_map(Result::err);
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
    lifecycle: Arc<StandaloneLifecycle>,
    context: NestApplicationContext,
    transports: Arc<TransportRegistry>,
}
#[derive(Default)]
struct StandaloneLifecycle {
    gate: tokio::sync::Mutex<Option<Arc<dyn NativeWebSocketAdapter>>>,
    initialized: std::sync::atomic::AtomicBool,
    terminated: std::sync::atomic::AtomicBool,
    hooks: std::sync::atomic::AtomicBool,
    hybrid: std::sync::atomic::AtomicBool,
    sequence: std::sync::atomic::AtomicUsize,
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
            lifecycle: Default::default(),
            context,
            transports,
        })
    }
    pub fn getTransportServer(&self) -> Arc<dyn NativeTransport> {
        self.transports.state.lock().unwrap().entries[0]
            .driver
            .clone()
    }
    pub fn on(
        &self,
        event: &str,
        callback: nest_common::interfaces::TransportEventCallback,
    ) -> Result<(), String> {
        if self
            .getTransportServer()
            .onTransportEvent(event, callback.clone())
        {
            return Ok(());
        }
        if !matches!(
            event,
            "status" | "registered" | "starting" | "running" | "stopping" | "failed"
        ) {
            return Err(format!("unsupported transport event {event}"));
        }
        self.transports
            .subscribers
            .lock()
            .unwrap()
            .push((event.to_owned(), callback));
        Ok(())
    }
    pub fn unwrap(&self) -> nest_common::Instance {
        self.getTransportServer()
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
        self.init().await?;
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
        let mut state = self.lifecycle.gate.lock().await;
        let transport = self.transports.closeAll().await;
        let sockets = match state.take() {
            Some(adapter) => adapter.close().await,
            None => Ok(()),
        };
        if self.lifecycle.terminated.swap(true, Ordering::AcqRel)
            || self.lifecycle.hybrid.load(Ordering::Acquire)
        {
            return transport.and(sockets);
        }
        let lifecycle = self.context.close(signal).await;
        transport.and(sockets).and(lifecycle)
    }
}

use std::sync::atomic::Ordering;
impl NativeMicroservice {
    /// Like Nest's createServer, select a transport without starting it.
    pub fn createServer(&self, driver: Arc<dyn NativeTransport>) -> Result<&Self, String> {
        let _guard = self
            .lifecycle
            .gate
            .try_lock()
            .map_err(|_| "microservice lifecycle in progress")?;
        let _registry = self
            .transports
            .gate
            .try_lock()
            .map_err(|_| "transport lifecycle in progress")?;
        self.context.assertOpen()?;
        let mut state = self.transports.state.lock().unwrap();
        if state.closing || self.lifecycle.terminated.load(Ordering::Acquire) {
            return Err("Microservice is closed".into());
        }
        if self.lifecycle.initialized.load(Ordering::Acquire)
            || state.entries[0].listenersRegistered
            || state.entries[0].state != TransportState::Registered
        {
            return Err("use replaceServer().await after initialization".into());
        }
        let previous = std::mem::replace(&mut state.entries[0].driver, driver);
        drop(state);
        drop(previous);
        Ok(self)
    }
    /// Rust extension for a live service. The operation remains owned by the
    /// runtime if the caller drops its future mid-transition.
    pub async fn replaceServer(&self, driver: Arc<dyn NativeTransport>) -> Result<(), String> {
        let app = self.clone();
        tokio::spawn(async move { app.replace_inner(driver).await })
            .await
            .map_err(|err| err.to_string())?
    }
    async fn replace_inner(&self, driver: Arc<dyn NativeTransport>) -> Result<(), String> {
        let _lifecycle = self.lifecycle.gate.lock().await;
        let registry = &self.transports;
        let _registry = registry.gate.lock().await;
        self.context.assertOpen()?;
        let old = {
            let state = registry.state.lock().unwrap();
            if state.closing || self.lifecycle.terminated.load(Ordering::Acquire) {
                return Err("Microservice is closed".into());
            }
            state.entries[0].clone()
        };
        if Arc::ptr_eq(&old.driver, &driver) {
            return Ok(());
        }
        let mut next = ConnectedTransport {
            driver,
            state: TransportState::Registered,
            listenersRegistered: false,
            ..old.clone()
        };
        if old.listenersRegistered {
            let ctx = self
                .context
                .clone()
                .withApplicationConfig(next.config.clone());
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                next.driver.registerListeners(&ctx, next.config.clone())
            }))
            .unwrap_or_else(|_| Err("new listener registration panicked".into()));
            if let Err(err) = result {
                let _ = crate::helpers::rethrow::invoke_callback(|| next.driver.stop()).await;
                return Err(err);
            }
            next.listenersRegistered = true;
        }
        let running = old.state == TransportState::Running;
        if running || old.listenersRegistered {
            if let Err(err) = registry.stopOne(0, &old.driver).await {
                let _ = crate::helpers::rethrow::invoke_callback(|| next.driver.stop()).await;
                return Err(err);
            }
        }
        {
            let mut state = registry.state.lock().unwrap();
            state.entries[0] = next.clone();
            state.stopped.remove(&0);
        }
        if running && let Err(err) = registry.startOne(0, next, self.context.clone()).await {
            let previous = ConnectedTransport {
                state: TransportState::Registered,
                ..old
            };
            {
                let mut state = registry.state.lock().unwrap();
                state.entries[0] = previous.clone();
                state.stopped.remove(&0);
            }
            return match registry.startOne(0, previous, self.context.clone()).await {
                Ok(()) => Err(format!(
                    "replacement failed, previous transport restored: {err}"
                )),
                Err(restore) => Err(format!(
                    "replacement failed: {err}, rollback failed: {restore}"
                )),
            };
        }
        Ok(())
    }
    pub fn onPayload(
        &self,
        key: impl Into<nest_common::interfaces::TransportEventKey>,
        callback: nest_common::interfaces::TransportPayloadCallback,
    ) -> Result<(), String> {
        self.getTransportServer()
            .onTransportPayload(key.into(), callback)
            .then_some(())
            .ok_or_else(|| "transport does not expose structured events".into())
    }
    pub fn statusStream(
        &self,
    ) -> Result<impl futures_util::Stream<Item = String> + Send + 'static, String> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let weak = tx.downgrade();
        self.status(Arc::new(move |value| {
            if let Some(sender) = weak.upgrade() {
                let _ = sender.send(value.into());
            }
        }))?;
        Ok(futures_util::stream::unfold(
            (tx, rx),
            |(tx, mut rx)| async move {
                let value = rx.recv().await?;
                Some((value, (tx, rx)))
            },
        ))
    }
    pub fn status(
        &self,
        callback: nest_common::interfaces::TransportEventCallback,
    ) -> Result<(), String> {
        self.on("status", callback)
    }
    pub fn useWebSocketAdapter(&self, adapter: Arc<dyn NativeWebSocketAdapter>) -> &Self {
        self.context
            .applicationConfig()
            .setIoAdapter(Arc::new(adapter));
        self
    }
    pub fn registerPreRequestHook(&self, hooks: Vec<nest_common::PreRequestHook>) -> &Self {
        self.context.applicationConfig().registerPreRequestHook(
            hooks
                .into_iter()
                .map(|hook| Arc::new(hook) as nest_common::Instance)
                .collect(),
        );
        self
    }
    fn applyInstanceDecoratorIfRegistered<T: Send + Sync + 'static>(
        &self,
        value: T,
    ) -> nest_common::Instance {
        let value = Arc::new(value) as nest_common::Instance;
        let Some(decorator) = self
            .context
            .container()
            .contextOptions()
            .instanceDecorator
            .clone()
        else {
            return value;
        };
        crate::helpers::safe_instance_decorator::makeSafeInstanceDecorator(
            move |instance: nest_common::Instance| {
                let result = decorator(instance)?;
                if !result.is::<T>() {
                    return Err("instanceDecorator changed enhancer type".into());
                }
                Ok(result)
            },
        )(value)
    }
    fn recordEnhancers(&self, kind: &str, count: usize) {
        let container = self.context.container();
        if !container.contextOptions().snapshot {
            return;
        }
        for _ in 0..count {
            let id = self.lifecycle.sequence.fetch_add(1, Ordering::Relaxed);
            container.serializedGraph().insertOrphanedEnhancer(
                crate::inspector::interfaces::extras_interface::OrphanedEnhancerDefinition {
                    subtype: kind.into(),
                    r#ref: format!("rpc-direct-{kind}-{id}"),
                },
            );
        }
    }
    pub async fn registerListeners(&self) -> Result<(), String> {
        if !self.context.container().contextOptions().preview {
            self.transports.prepareAll(&self.context).await?;
        }
        Ok(())
    }
    pub async fn registerModules(&self) -> Result<(), String> {
        let mut state = self.lifecycle.gate.lock().await;
        self.context.assertOpen()?;
        if self.lifecycle.terminated.load(Ordering::Acquire) {
            return Err("Microservice is closed".into());
        }
        if self.lifecycle.initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.lifecycle.hybrid.load(Ordering::Acquire) {
            self.registerListeners().await?;
            self.setIsInitialized(true);
            return Ok(());
        }
        let config = self.context.applicationConfig();
        let socket = config
            .getIoAdapter()
            .and_then(|a| a.downcast_ref::<Arc<dyn NativeWebSocketAdapter>>().cloned());
        let setup = async {
            if let Some(adapter) = &socket {
                adapter.rejectClients()?;
                adapter
                    .register(
                        self.context.clone(),
                        config,
                        Arc::new(crate::adapters::MemoryHttpAdapter),
                    )
                    .await?;
            }
            self.registerListeners().await?;
            if !self.lifecycle.hooks.load(Ordering::Acquire) {
                self.context.init().await?;
                self.setIsInitHookCalled(true);
            }
            if let Some(adapter) = &socket {
                adapter.acceptClients()?;
            }
            Ok::<(), String>(())
        }
        .await;
        if let Err(error) = setup {
            if let Some(adapter) = socket {
                let _ = adapter.close().await;
            }
            return Err(error);
        }
        *state = socket;
        self.setIsInitialized(true);
        Ok(())
    }
    pub async fn init(&self) -> Result<&Self, String> {
        self.registerModules().await?;
        Ok(self)
    }
    pub fn setIsInitialized(&self, value: bool) {
        self.lifecycle.initialized.store(value, Ordering::Release);
    }
    pub fn setIsTerminated(&self, value: bool) {
        self.lifecycle.terminated.store(value, Ordering::Release);
    }
    pub fn setIsInitHookCalled(&self, value: bool) {
        self.lifecycle.hooks.store(value, Ordering::Release);
    }
    pub fn setIsConnectedToApplication(&self, value: bool) {
        self.lifecycle.hybrid.store(value, Ordering::Release);
    }
    pub fn useGlobalFilters(
        &self,
        values: Vec<nest_common::contracts::external_filter::ExternalFilterMetadata>,
    ) -> Result<&Self, String> {
        let count = values.len();
        self.context
            .applicationConfig()
            .useGlobalFilters(
                values
                    .into_iter()
                    .map(|v| self.applyInstanceDecoratorIfRegistered(v))
                    .collect(),
            )
            .map_err(|err| err.to_string())?;
        self.recordEnhancers("filter", count);
        Ok(self)
    }
    pub fn useGlobalGuards(
        &self,
        values: Vec<nest_common::contracts::guard::Guard>,
    ) -> Result<&Self, String> {
        let count = values.len();
        self.context
            .applicationConfig()
            .useGlobalGuards(
                values
                    .into_iter()
                    .map(|v| self.applyInstanceDecoratorIfRegistered(v))
                    .collect(),
            )
            .map_err(|err| err.to_string())?;
        self.recordEnhancers("guard", count);
        Ok(self)
    }
    pub fn useGlobalPipes(
        &self,
        values: Vec<nest_common::contracts::pipe::PipeTransform>,
    ) -> Result<&Self, String> {
        let count = values.len();
        self.context
            .applicationConfig()
            .useGlobalPipes(
                values
                    .into_iter()
                    .map(|v| self.applyInstanceDecoratorIfRegistered(v))
                    .collect(),
            )
            .map_err(|err| err.to_string())?;
        self.recordEnhancers("pipe", count);
        Ok(self)
    }
    pub fn useGlobalInterceptors(
        &self,
        values: Vec<nest_common::contracts::interceptor::NestInterceptor>,
    ) -> Result<&Self, String> {
        let count = values.len();
        self.context
            .applicationConfig()
            .useGlobalInterceptors(
                values
                    .into_iter()
                    .map(|v| self.applyInstanceDecoratorIfRegistered(v))
                    .collect(),
            )
            .map_err(|err| err.to_string())?;
        self.recordEnhancers("interceptor", count);
        Ok(self)
    }
}
