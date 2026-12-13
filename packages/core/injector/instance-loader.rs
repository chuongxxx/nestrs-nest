use super::{
    container::NestContainer,
    injector::{DependencyPreparationError, Injector},
    instance_wrapper::InstanceWrapper,
    module::{HostCollection, Module, WrapperCollection},
};
use crate::inspector::GraphInspector;
use std::{
    collections::HashSet,
    future::Future,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
};
type Logger = Arc<dyn Fn(&str) + Send + Sync>;
struct ThreadWake(thread::Thread);
impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}
#[derive(Default)]
struct Cancellation {
    cancelled: AtomicBool,
    coordinator: Mutex<Option<thread::Thread>>,
}
impl Cancellation {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
    fn register_coordinator(&self) {
        *self.coordinator.lock().unwrap() = Some(thread::current());
    }
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(coordinator) = self.coordinator.lock().unwrap().take() {
            coordinator.unpark();
        }
    }
}
struct CancelOnDrop(Arc<Cancellation>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
fn drive<F: Future>(future: F, cancellation: Option<&Cancellation>) -> Option<F::Output> {
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if cancellation.is_some_and(Cancellation::is_cancelled) {
            return None;
        }
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return Some(value),
            Poll::Pending => thread::park(),
        }
    }
}
pub(crate) fn block_on<F: Future>(future: F) -> F::Output {
    drive(future, None).unwrap()
}
// Shared only within one bootstrap. Capture the first rejection when the
// worker completes, before waiting for siblings to release their resources.
struct LoadBatch {
    slots: Arc<tokio::sync::Semaphore>,
    first_error: std::sync::OnceLock<String>,
}
impl LoadBatch {
    fn record(&self, result: Result<(), String>) -> Result<(), String> {
        if let Err(error) = &result {
            self.first_error.get_or_init(|| error.clone());
        }
        result
    }
}
#[derive(Clone)]
pub struct InstanceLoader {
    container: Arc<NestContainer>,
    injector: Injector,
    workers: usize,
    logger: Option<Logger>,
    lazy_build: bool,
}
impl InstanceLoader {
    pub fn new(container: Arc<NestContainer>, injector: Injector, workers: usize) -> Self {
        let owner = Arc::downgrade(&container);
        Self {
            container,
            injector,
            workers: workers.max(1),
            logger: Some(Arc::new(move |name| {
                use crate::helpers::messages::{MODULE_INIT_MESSAGE, shortClassName};
                if let Some(container) = owner.upgrade() {
                    container.logger().log(MODULE_INIT_MESSAGE(shortClassName(name)));
                }
            })),
            lazy_build: false,
        }
    }
    pub(crate) fn for_lazy_build(mut self) -> Self {
        self.lazy_build = true;
        self
    }
    pub fn setLogger(&mut self, logger: Option<Logger>) {
        self.logger = logger;
    }
    pub async fn createInstancesOfDependencies(
        &self,
        modules: Option<Vec<Arc<Module>>>,
    ) -> Result<(), String> {
        self.create_instances_detailed(modules)
            .await
            .map_err(|error| error.to_string())
    }
    pub(crate) async fn create_instances_detailed(
        &self,
        modules: Option<Vec<Arc<Module>>>,
    ) -> Result<(), DependencyPreparationError> {
        let _graph = self.container.tryGraphRead()?;
        if !Arc::ptr_eq(&self.container, self.injector.container()) {
            return Err("instance loader injector belongs to another container".into());
        }
        let mut seen = HashSet::new();
        let mut modules = modules.unwrap_or_else(|| self.container.getModules().values());
        modules.retain(|module| seen.insert(Arc::as_ptr(module) as usize));
        for module in &modules {
            self.ensure_module(module)?;
        }
        for module in &modules {
            module.set_bootstrap_ready(false);
        }
        let result = async {
            self.createPrototypes(&modules);
            // Validate graph before any provider factory executes. All phases
            // share the same preparation and loader options.
            for module in &modules {
                for (_, w) in module
                    .providers()
                    .into_iter()
                    .chain(module.injectables())
                    .chain(module.controllers())
                {
                    if !w.isDetached() {
                        self.injector.prepare_detailed(module, &w)?;
                    }
                }
            }
            self.createInstances(modules.clone())
                .await
                .map_err(DependencyPreparationError::from)
        }
        .await;
        // Inspect a coherent full live graph, including already loaded modules
        // when this invocation handles only a lazy-load subset. Discovery
        // itself reads live collections, so no alias/removed-wrapper index is needed.
        if self.container.contextOptions().snapshot && !self.lazy_build {
            let inspector = GraphInspector::new(self.container.clone());
            inspector.inspectModules(None);
            if let Err(error) = &result {
                inspector.registerPartial(error.graph_cause());
            }
        }
        if result.is_ok() {
            for module in &modules {
                module.set_bootstrap_ready(true);
            }
        }
        result
    }
    fn ensure_module(&self, module: &Arc<Module>) -> Result<(), String> {
        if self
            .container
            .getModuleByKey(&module.token())
            .is_some_and(|current| Arc::ptr_eq(&current, module))
        {
            Ok(())
        } else {
            Err(format!(
                "module {} was removed or is not registered in this container",
                module.name()
            ))
        }
    }
    fn createPrototypes(&self, modules: &[Arc<Module>]) {
        for m in modules {
            self.createPrototypesOfProviders(m);
            self.createPrototypesOfInjectables(m);
            self.createPrototypesOfControllers(m);
        }
    }
    fn createPrototypesOfProviders(&self, m: &Module) {
        self.create_prototypes(m.providers());
    }
    fn createPrototypesOfInjectables(&self, m: &Module) {
        self.create_prototypes(m.injectables());
    }
    fn createPrototypesOfControllers(&self, m: &Module) {
        self.create_prototypes(m.controllers());
    }
    fn create_prototypes(&self, wrappers: WrapperCollection) {
        for (_, w) in wrappers {
            if !w.isDetached() {
                self.injector.loadPrototype(&w);
            }
        }
    }
    async fn load_job(
        &self,
        module: &Arc<Module>,
        wrapper: &Arc<InstanceWrapper>,
        phase: HostCollection,
    ) -> Result<(), String> {
        if wrapper.isDetached() {
            return Ok(());
        }
        self.ensure_module(module)?;
        // Catch panics at the job boundary on both executors. The Injector's
        // settlement guard is dropped before the error is returned.
        let mut task = pin!(async {
            match phase {
                HostCollection::Providers => self.injector.loadProvider(wrapper, module).await,
                HostCollection::Injectables => self.injector.loadInjectable(wrapper, module).await,
                HostCollection::Controllers => self.injector.loadController(wrapper, module).await,
                _ => unreachable!(),
            }
        });
        std::future::poll_fn(|cx| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if self.lazy_build {
                    crate::injector::lazy_module_loader::lazy_module_loader::with_lazy_build_scope(
                        &self.container,
                        || {
                            self.container
                                .with_graph_internal_read(|| task.as_mut().poll(cx))
                        },
                    )
                } else {
                    task.as_mut().poll(cx)
                }
            }))
            .unwrap_or_else(|_| {
                Poll::Ready(Err(format!(
                    "provider initialization panicked: {}",
                    wrapper.name
                )))
            })
        })
        .await
    }
    fn log_modules(&self, modules: &[Arc<Module>]) -> Result<(), String> {
        for module in modules {
            self.ensure_module(module)?;
            if self.isModuleWhitelisted(module.name())
                && let Some(logger) = &self.logger
            {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if self.lazy_build { crate::injector::lazy_module_loader::lazy_module_loader::with_lazy_build_scope(&self.container, || self.container.with_graph_internal_read(|| logger(module.name()))) } else { logger(module.name()) }
                }))
                    .map_err(|_| {
                        format!("module initialization logger panicked: {}", module.name())
                    })?;
            }
        }
        Ok(())
    }
    async fn createInstances(&self, modules: Vec<Arc<Module>>) -> Result<(), String> {
        // Keep async constructors inside Tokio when a reactor is available.
        if tokio::runtime::Handle::try_current().is_ok() {
            return self.createInstancesOnRuntime(&modules).await;
        }
        self.createInstancesOnThreads(modules).await
    }
    async fn createInstancesOnThreads(&self, modules: Vec<Arc<Module>>) -> Result<(), String> {
        let loader = self.clone();
        let cancel = Arc::new(Cancellation::default());
        let guard = CancelOnDrop(cancel.clone());
        let completion = Arc::new(Mutex::new((None::<Result<(), String>>, None::<Waker>)));
        let worker_completion = completion.clone();
        thread::Builder::new()
            .name("nest-core-init".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    cancel.register_coordinator();
                    if cancel.is_cancelled() {
                        return Err("instance loading cancelled".into());
                    }
                    let jobs = modules.iter().map(|module| {
                        module.providers().len() + module.injectables().len() + module.controllers().len()
                    }).sum::<usize>();
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(loader.workers.min(jobs.max(1)))
                        .enable_all()
                        .build()
                        .map_err(|error| error.to_string())?;
                    let _entered = runtime.enter();
                    drive(loader.createInstancesOnRuntime(&modules), Some(&cancel))
                        .unwrap_or_else(|| Err("instance loading cancelled".into()))
                }))
                .unwrap_or_else(|_| Err("provider initialization panicked".into()));
                let waker = {
                    let mut s = worker_completion.lock().unwrap();
                    s.0 = Some(result);
                    s.1.take()
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
            })
            .map_err(|e| e.to_string())?;
        let result = std::future::poll_fn(|cx| {
            let mut s = completion.lock().unwrap();
            if let Some(result) = s.0.take() {
                Poll::Ready(result)
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
        drop(guard);
        result
    }
    async fn createInstancesOnRuntime(&self, modules: &[Arc<Module>]) -> Result<(), String> {
        // Bound active jobs across the entire graph, but keep phase boundaries
        // local to the module. Never hold a permit while waiting for a phase.
        let batch = Arc::new(LoadBatch {
            slots: Arc::new(tokio::sync::Semaphore::new(
                self.workers.min(tokio::sync::Semaphore::MAX_PERMITS),
            )),
            first_error: Default::default(),
        });
        futures_util::future::join_all(modules.iter().map(|module| {
            let batch = batch.clone();
            async move {
                let result = async {
                    self.createInstancesOfProviders(module, &batch).await?;
                    self.createInstancesOfInjectables(module, &batch).await?;
                    self.createInstancesOfControllers(module, &batch).await?;
                    self.log_modules(std::slice::from_ref(module))
                }.await;
                let _ = batch.record(result);
            }
        })).await;
        batch.first_error.get().cloned().map_or(Ok(()), Err)
    }

    async fn createInstancesOfProviders(&self, module: &Arc<Module>, batch: &Arc<LoadBatch>) -> Result<(), String> {
        self.run_phase(module, module.providers(), HostCollection::Providers, batch).await
    }
    async fn createInstancesOfInjectables(&self, module: &Arc<Module>, batch: &Arc<LoadBatch>) -> Result<(), String> {
        self.run_phase(module, module.injectables(), HostCollection::Injectables, batch).await
    }
    async fn createInstancesOfControllers(&self, module: &Arc<Module>, batch: &Arc<LoadBatch>) -> Result<(), String> {
        self.run_phase(module, module.controllers(), HostCollection::Controllers, batch).await
    }

    async fn run_phase(
        &self,
        module: &Arc<Module>,
        wrappers: WrapperCollection,
        phase: HostCollection,
        batch: &Arc<LoadBatch>,
    ) -> Result<(), String> {
        let mut running = tokio::task::JoinSet::new();
        let mut jobs = wrappers.into_iter();
        let mut first_error = None;
        loop {
            while running.len() < self.workers {
                let Some((_, wrapper)) = jobs.next() else { break };
                let permit = batch.slots.clone().acquire_owned().await
                    .map_err(|_| "instance loader closed".to_owned())?;
                let loader = self.clone();
                let module = module.clone();
                let batch = batch.clone();
                running.spawn(async move {
                    let _permit = permit;
                    batch.record(loader.load_job(&module, &wrapper, phase).await)
                });
            }
            let Some(result) = running.join_next().await else { break };
            let result = result.map_err(|e| format!("provider initialization task failed: {e}"))?;
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
    fn isModuleWhitelisted(&self, name: &str) -> bool {
        name != "InternalCoreModule"
    }
}
