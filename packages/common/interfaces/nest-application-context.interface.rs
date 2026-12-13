#[derive(Clone, Copy)]
pub struct GetOrResolveOptions {
    pub strict: bool,
    pub each: bool,
}
impl Default for GetOrResolveOptions {
    fn default() -> Self {
        Self {
            strict: true,
            each: false,
        }
    }
}
use crate::InjectionToken;
use std::{future::Future, pin::Pin};
pub type ApplicationFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;
#[derive(Clone, Default)]
pub struct SelectOptions {
    pub abortOnError: bool,
}
pub trait INestApplicationContext: Send + Sync {
    type InstanceResult;
    type ContextId;
    type ModuleDefinition;
    fn select<'a>(&'a self, definition: &'a Self::ModuleDefinition) -> ApplicationFuture<'a, Self>
    where
        Self: Sized;
    fn resolve<'a>(
        &'a self,
        token: &'a InjectionToken,
        context: Option<Self::ContextId>,
        options: Option<GetOrResolveOptions>,
    ) -> ApplicationFuture<'a, Self::InstanceResult>;
    fn registerRequestByContextId(
        &self,
        request: crate::Instance,
        context: &Self::ContextId,
    ) -> Result<(), String>;
    fn useLogger(&self, logger: Option<crate::contracts::http_error::LogSink>);
    fn useLoggerService(&self, logger: std::sync::Arc<dyn crate::LoggerService>) {
        self.useLogger(Some(std::sync::Arc::new(move |message| {
            logger.log(message.into())
        })));
    }
    fn useLogLevels(&self, levels: Vec<crate::LogLevel>) {
        let logger = crate::ConsoleLogger::new(crate::ConsoleLoggerOptions {
            logLevels: Some(levels),
            ..Default::default()
        });
        self.useLoggerService(std::sync::Arc::new(logger));
    }
    fn flushLogs(&self);
    fn enableShutdownHooksWithOptions(
        &self,
        signals: &[crate::ShutdownSignal],
        options: crate::ShutdownHooksOptions,
    ) -> Result<ApplicationFuture<'static, ()>, String>;
    fn enableShutdownHooks(
        &self,
        signals: &[crate::ShutdownSignal],
    ) -> Result<ApplicationFuture<'static, ()>, String>;
    fn init(&self) -> ApplicationFuture<'_, &Self>;
    fn get(
        &self,
        token: &InjectionToken,
        options: Option<GetOrResolveOptions>,
    ) -> Result<Self::InstanceResult, String>;
    fn close(&self, signal: Option<String>) -> ApplicationFuture<'_, ()>;

    fn selectWithOptions<'a>(
        &'a self,
        definition: &'a Self::ModuleDefinition,
        options: SelectOptions,
    ) -> ApplicationFuture<'a, Self>
    where
        Self: Sized;
}
