use super::super::{
    repl_context::{ModuleDebugEntry, ReplContext},
    repl_function::ReplFunction,
    repl_interfaces::*,
};
use crate::injector::instance_wrapper::InjectionToken;
use indexmap::IndexMap;
pub struct DebugReplFn;
impl DebugReplFn {
    fn printCollection(title: &str, entries: &IndexMap<String, InjectionToken>, out: &mut String) {
        if !entries.is_empty() {
            out.push_str(&format!(" - {title}:\n"));
            for name in entries.keys() {
                out.push_str(&format!("  ◻ {name}\n"));
            }
        }
    }
    fn printCtrlsAndProviders(moduleName: &str, entry: &ModuleDebugEntry, out: &mut String) {
        out.push_str(&format!("{moduleName}:\n"));
        Self::printCollection("controllers", &entry.controllers, out);
        Self::printCollection("providers", &entry.providers, out);
    }
}
impl ReplFunction for DebugReplFn {
    fn fnDefinition(&self) -> ReplFnDefinition {
        ReplFnDefinition::new(
            "debug",
            "Print registered modules, controllers and providers.",
            "(module?: string) => void",
            &[],
        )
    }
    fn action<'a>(&'a self, ctx: &'a ReplContext, args: &'a [String]) -> ReplFuture<'a> {
        Box::pin(async move {
            let mut out = String::from("\n");
            let entries = ctx.liveModuleDebug();
            match args {
                [] => {
                    for (_, name, entry) in &entries {
                        Self::printCtrlsAndProviders(name, entry, &mut out);
                    }
                }
                [name] => {
                    let key = ctx.moduleKey(name)?;
                    let (_, name, entry) = entries
                        .iter()
                        .find(|(token, _, _)| token == &key)
                        .ok_or_else(|| {
                            format!("{name} has not been found in the modules registry")
                        })?;
                    Self::printCtrlsAndProviders(name, entry, &mut out);
                }
                _ => return Err("debug expects zero or one module".into()),
            };
            out.push('\n');
            Ok(ReplValue::Text(out))
        })
    }
}
