#![forbid(unsafe_code)]
#![allow(non_snake_case)]
#[path = "interfaces/index.rs"]
pub mod interfaces;
#[path = "services/index.rs"]
pub mod services;
pub mod test;
pub use interfaces::MockFactory;
#[path = "testing-injector.rs"]
pub mod testing_injector;
pub use testing_injector::TestingInjector;
#[path = "testing-instance-loader.rs"]
pub mod testing_instance_loader;
pub use services::*;
pub use testing_instance_loader::TestingInstanceLoader;
#[derive(Default, Clone, Copy)]
pub enum ModuleIdGeneratorAlgorithm {
    #[default]
    Reference,
    DeepHash,
}
#[path = "testing-module.rs"]
pub mod testing_module;
#[path = "testing-module.builder.rs"]
pub mod testing_module_builder;
pub use test::Test;
pub use testing_module::TestingModule;
pub use testing_module_builder::{
    OverrideBy, OverrideByFactoryOptions, OverrideModule, TestingModuleBuilder,
    TestingModuleOptions,
};
