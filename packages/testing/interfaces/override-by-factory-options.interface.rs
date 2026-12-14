use nest_core::injector::instance_wrapper::{DependencySpec, ProviderFactory};
pub struct OverrideByFactoryOptions {
    pub inject: Vec<DependencySpec>,
    pub factory: ProviderFactory,
}
