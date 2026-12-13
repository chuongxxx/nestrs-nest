use crate::TestingModule;
use nest_core::{
    IEntryNestModule, NestFactory, NestFactoryOptions,
    errors::exception_handler::LogSink,
    injector::instance_wrapper::{
        DependencySpec, InjectionToken, Instance, NativeConstructor, Provider, ProviderFactory,
        ProviderOverride,
    },
    interfaces::{
        module_definition_interface::NativeInjectable, module_override_interface::ModuleOverride,
    },
    nest_factory::{BootstrapMocker, BootstrapOverride, BootstrapOverrides},
};

#[derive(Clone, Copy, Debug, Default)]
pub struct TestingModuleOptions {
    pub preview: bool,
    pub snapshot: bool,
}
pub struct OverrideByFactoryOptions {
    pub inject: Vec<DependencySpec>,
    pub factory: ProviderFactory,
}

pub struct TestingModuleBuilder {
    module: IEntryNestModule,
    options: NestFactoryOptions,
    overrides: BootstrapOverrides,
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
    pub fn useMocker(mut self, mocker: BootstrapMocker) -> Self {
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
    pub async fn compile(mut self, options: TestingModuleOptions) -> Result<TestingModule, String> {
        self.options.context.preview = options.preview;
        self.options.context.snapshot = options.snapshot;
        NestFactory::compileModule(&self.module, self.options, self.overrides)
            .await
            .map(TestingModule::new)
    }
}

pub struct OverrideBy {
    builder: TestingModuleBuilder,
    token: InjectionToken,
    isProvider: bool,
}
impl OverrideBy {
    fn useProvider(mut self, provider: impl Into<ProviderOverride>) -> TestingModuleBuilder {
        let replacement = BootstrapOverride {
            token: self.token,
            provider: provider.into(),
            isProvider: self.isProvider,
        };
        self.builder.overrides.providers.retain(|override_| {
            override_.token != replacement.token || override_.isProvider != replacement.isProvider
        });
        self.builder.overrides.providers.push(replacement);
        self.builder
    }
    pub fn useValue(self, value: Instance) -> TestingModuleBuilder {
        self.useProvider(Provider::Value(value))
    }
    pub fn useClass<T: NativeInjectable>(self) -> TestingModuleBuilder {
        self.useProvider(T::provider())
    }
    pub fn useExisting(self, token: InjectionToken) -> TestingModuleBuilder {
        self.useProvider(Provider::Existing(token))
    }
    pub fn useFactory(self, options: OverrideByFactoryOptions) -> TestingModuleBuilder {
        let inject = options
            .inject
            .iter()
            .map(|dependency| dependency.token.clone())
            .collect();
        let constructor = NativeConstructor {
            dependencies: options.inject,
            properties: Vec::new(),
            factory: options.factory,
        };
        self.useProvider(
            ProviderOverride::from(Provider::Factory { inject }).with_constructor(constructor),
        )
    }
}
pub struct OverrideModule {
    builder: TestingModuleBuilder,
    module: IEntryNestModule,
}
impl OverrideModule {
    pub fn useModule(mut self, replacement: IEntryNestModule) -> TestingModuleBuilder {
        // Replacing an existing Map key leaves its insertion position unchanged.
        for entry in &mut self.builder.options.overrides {
            let same = match (&entry.moduleToReplace, &self.module) {
                (IEntryNestModule::Static(a), IEntryNestModule::Static(b)) => {
                    a.module.registration.token == b.module.registration.token
                }
                (IEntryNestModule::Dynamic(a), IEntryNestModule::Dynamic(b)) => {
                    std::sync::Arc::ptr_eq(a, b)
                }
                _ => false,
            };
            if same {
                entry.newModule = replacement;
                return self.builder;
            }
        }
        self.builder.options.overrides.push(ModuleOverride {
            moduleToReplace: self.module,
            newModule: replacement,
        });
        self.builder
    }
}
