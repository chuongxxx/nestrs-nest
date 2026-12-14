pub use crate::interfaces::{OverrideBy, OverrideByFactoryOptions, OverrideModule};
use crate::{MockFactory, TestingInstanceLoader, TestingModule};
use nest_core::{
    IEntryNestModule, NestFactoryOptions, errors::exception_handler::LogSink,
    injector::instance_wrapper::InjectionToken, nest_factory::BootstrapOverrides,
};
#[derive(Clone, Copy, Debug, Default)]
pub struct TestingModuleOptions {
    pub preview: bool,
    pub snapshot: bool,
}
pub struct TestingModuleBuilder {
    module: IEntryNestModule,
    pub(crate) options: NestFactoryOptions,
    pub(crate) overrides: BootstrapOverrides,
}
impl TestingModuleBuilder {
    pub fn new(module: IEntryNestModule) -> Self {
        Self {
            module,
            options: NestFactoryOptions::default(),
            overrides: BootstrapOverrides::default(),
        }
        .setLoggerService(std::sync::Arc::new(crate::TestingLogger::default()))
    }
    pub fn withModuleIdGeneratorAlgorithm(
        mut self,
        algorithm: crate::ModuleIdGeneratorAlgorithm,
    ) -> Self {
        self.options.context.deepHash =
            matches!(algorithm, crate::ModuleIdGeneratorAlgorithm::DeepHash);
        self
    }
    pub fn instrument(
        mut self,
        decorator: nest_core::injector::container::InstanceDecorator,
    ) -> Self {
        self.options.context.instanceDecorator = Some(decorator);
        self
    }
    pub fn setLoggerService(self, service: std::sync::Arc<dyn nest_common::LoggerService>) -> Self {
        self.setLogger(Some(std::sync::Arc::new(move |line| {
            let (level, message) = if let Some(warn) = line.strip_prefix("[WARN] ") {
                (nest_common::LogLevel::Warn, warn)
            } else {
                (nest_common::LogLevel::Log, line)
            };
            service.write(nest_common::LogEntry {
                level,
                message: message.into(),
                context: Some("Testing".into()),
                stack: None,
            });
        })))
    }
    pub fn setLogger(mut self, sink: Option<LogSink>) -> Self {
        self.options.context.logger.sink = sink;
        self
    }
    pub fn setWorkers(mut self, workers: usize) -> Self {
        self.options.workers = workers.max(1);
        self
    }
    pub fn useMocker(mut self, mocker: MockFactory) -> Self {
        self.overrides.mocker = Some(mocker);
        self
    }
    pub fn overrideProvider(self, token: InjectionToken) -> OverrideBy {
        self.overrideToken(token, true)
    }
    pub fn overrideGuard(self, token: InjectionToken) -> OverrideBy {
        self.overrideToken(token, false)
    }
    pub fn overridePipe(self, token: InjectionToken) -> OverrideBy {
        self.overrideToken(token, false)
    }
    pub fn overrideInterceptor(self, token: InjectionToken) -> OverrideBy {
        self.overrideToken(token, false)
    }
    pub fn overrideFilter(self, token: InjectionToken) -> OverrideBy {
        self.overrideToken(token, false)
    }
    fn overrideToken(self, token: InjectionToken, isProvider: bool) -> OverrideBy {
        OverrideBy {
            builder: self,
            token,
            isProvider,
        }
    }
    pub fn overrideModule(self, module: IEntryNestModule) -> OverrideModule {
        OverrideModule {
            builder: self,
            module,
        }
    }
    pub async fn compile(self, options: TestingModuleOptions) -> Result<TestingModule, String> {
        TestingInstanceLoader::createInstancesOfDependencies(
            self.module,
            self.options,
            self.overrides,
            options,
        )
        .await
    }
}
