use nest_core::interfaces::module_definition_interface::{IntoModuleDefinition, ModuleDefinition};
pub use schedule::Scheduler;

#[derive(Default)]
pub struct ScheduleModule;

impl ScheduleModule {
    pub fn for_root() -> ModuleDefinition {
        schedule::ScheduleModule::forRoot(None)
            .into_module_definition()
            .expect("default schedule options are valid")
    }
}
