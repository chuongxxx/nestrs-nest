use crate::TestingModuleBuilder;
use nest_core::{IEntryNestModule, interfaces::module_override_interface::ModuleOverride};
pub struct OverrideModule {
    pub(crate) builder: TestingModuleBuilder,
    pub(crate) module: IEntryNestModule,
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
