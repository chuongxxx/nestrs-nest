use crate::{TestingInjector, TestingModule, TestingModuleOptions};
use nest_core::{
    IEntryNestModule, NestFactory, NestFactoryOptions, nest_factory::BootstrapOverrides,
};
pub struct TestingInstanceLoader;
impl TestingInstanceLoader {
    pub async fn createInstancesOfDependencies(
        module: IEntryNestModule,
        mut options: NestFactoryOptions,
        mut overrides: BootstrapOverrides,
        testing: TestingModuleOptions,
    ) -> Result<TestingModule, String> {
        options.context.preview = testing.preview;
        options.context.snapshot = testing.snapshot;
        if let Some(factory) = overrides.mocker.take() {
            let mut injector = TestingInjector::default();
            injector.setMocker(factory);
            overrides.mocker = Some(injector.intoMocker());
        }
        NestFactory::compileModule(&module, options, overrides)
            .await
            .map(TestingModule::new)
    }
}
