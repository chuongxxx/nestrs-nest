use super::{
    native_functions::*,
    repl_function::ReplFunction,
    repl_interfaces::{ReplFunctionClass, ReplValue},
    repl_logger::ReplLogger,
};
use crate::{
    injector::{
        instance_wrapper::{ContextId, InjectionToken},
        module::Module,
    },
    nest_application_context::NestApplicationContext,
};
use std::{collections::BTreeMap, sync::Arc};
#[derive(Clone, Default)]
pub struct ModuleDebugEntry {
    pub controllers: indexmap::IndexMap<String, InjectionToken>,
    pub providers: indexmap::IndexMap<String, InjectionToken>,
}
#[derive(Clone)]
pub enum ScopeEntry {
    Token(InjectionToken),
    Module(String),
    Function(String),
}
pub type ReplScope = BTreeMap<String, ScopeEntry>;
pub struct ReplContext {
    pub app: NestApplicationContext,
    pub logger: ReplLogger,
    pub debugRegistry: indexmap::IndexMap<String, ModuleDebugEntry>,
    pub globalScope: ReplScope,
    pub nativeFunctions: BTreeMap<String, Arc<dyn ReplFunction>>,
    /// Optional retained request contexts owned by the interactive session.
    contexts: BTreeMap<String, ContextId>,
}
impl ReplContext {
    pub fn new(
        app: NestApplicationContext,
        nativeFunctionsClassRefs: Vec<ReplFunctionClass>,
    ) -> Self {
        let mut context = Self {
            app,
            logger: Default::default(),
            debugRegistry: indexmap::IndexMap::new(),
            globalScope: BTreeMap::new(),
            nativeFunctions: BTreeMap::new(),
            contexts: BTreeMap::new(),
        };
        context.initializeContext();
        context.initializeNativeFunctions(nativeFunctionsClassRefs);
        context
    }
    pub fn writeToStdout(&self, text: &str) -> std::io::Result<()> {
        Self::writeTo(&mut std::io::stdout().lock(), text)
    }
    pub(crate) fn writeTo(output: &mut impl std::io::Write, text: &str) -> std::io::Result<()> {
        output.write_all(text.as_bytes())
    }
    pub(crate) fn liveModuleDebug(&self) -> Vec<(String, String, ModuleDebugEntry)> {
        let modules = self.app.container().getModules().values();
        let mut entries = Vec::new();
        for module in &modules {
            if module.name() == "InternalCoreModule" {
                continue;
            }
            let mut name = module.name().to_owned();
            if modules.iter().filter(|m| m.name() == module.name()).count() > 1 {
                name = format!("{name} ({})", module.token());
            }
            let collect = |wrappers: crate::injector::module::WrapperCollection| {
                wrappers
                    .into_iter()
                    .filter(|(token, wrapper)| !wrapper.isDetached() && token != module.metatype())
                    .map(|(token, wrapper)| (Self::stringifyToken(&token, &wrapper.name), token))
                    .filter(|(name, _)| !matches!(name.as_str(), "ApplicationConfig" | "ModuleRef"))
                    .collect()
            };
            entries.push((
                module.token(),
                name,
                ModuleDebugEntry {
                    controllers: collect(module.controllers()),
                    providers: collect(module.providers()),
                },
            ));
        }
        entries
    }
    fn initializeContext(&mut self) {
        let modules = self.app.container().getModules().values();
        self.debugRegistry.clear();
        self.globalScope
            .retain(|_, v| matches!(v, ScopeEntry::Function(_)));
        for module in modules {
            if module.name() == "InternalCoreModule" {
                continue;
            }
            let mut name = module.name().to_owned();
            if self.globalScope.contains_key(&name) {
                name = format!("{name} ({})", module.token());
            }
            self.introspectCollection(&module, &name, false);
            self.introspectCollection(&module, &name, true);
            self.globalScope
                .insert(name, ScopeEntry::Module(module.token()));
        }
        // Full native names can collide across dynamic modules; disambiguate via select().
    }
    pub fn refresh(&mut self) {
        self.initializeContext();
        let functions = self.nativeFunctions.clone();
        for (name, _) in functions {
            self.registerFunctionIntoGlobalScope(&name);
        }
    }
    fn introspectCollection(&mut self, module: &Module, key: &str, controllers: bool) {
        let wrappers = if controllers {
            module.controllers()
        } else {
            module.providers()
        };
        let mut entries = indexmap::IndexMap::new();
        for (token, wrapper) in wrappers {
            let name = Self::stringifyToken(&token, &wrapper.name);
            if wrapper.isDetached() || &token == module.metatype() || name == "ApplicationConfig" {
                continue;
            }
            self.globalScope
                .entry(name.clone())
                .or_insert_with(|| ScopeEntry::Token(token.clone()));
            if name != "ModuleRef" {
                entries.insert(name, token);
            }
        }
        let entry = self.debugRegistry.entry(key.into()).or_default();
        if controllers {
            entry.controllers = entries;
        } else {
            entry.providers = entries;
        }
    }
    fn stringifyToken(token: &InjectionToken, name: &str) -> String {
        match token {
            InjectionToken::String(s) => format!("\"{s}\""),
            InjectionToken::Type(_) => name.into(),
            InjectionToken::Symbol(id) => format!("Symbol({id})"),
        }
    }
    fn addNativeFunction(&mut self, native: Arc<dyn ReplFunction>) {
        let d = native.fnDefinition();
        for name in std::iter::once(d.name).chain(d.aliases) {
            self.nativeFunctions.insert(name.clone(), native.clone());
            self.registerFunctionIntoGlobalScope(&name);
        }
    }
    fn registerFunctionIntoGlobalScope(&mut self, name: &str) {
        self.globalScope
            .insert(name.into(), ScopeEntry::Function(name.into()));
    }
    fn initializeNativeFunctions(&mut self, custom: Vec<ReplFunctionClass>) {
        let builtin: Vec<Arc<dyn ReplFunction>> = vec![
            Arc::new(HelpReplFn),
            Arc::new(GetReplFn),
            Arc::new(ResolveReplFn),
            Arc::new(SelectReplFn),
            Arc::new(DebugReplFn),
            Arc::new(MethodsReplFn),
        ];
        for function in builtin.into_iter().chain(custom.iter().map(|f| f())) {
            self.addNativeFunction(function);
        }
    }
    pub fn token(&self, name: &str) -> Result<InjectionToken, String> {
        // Selected-module names take precedence over the global autocomplete registry.
        let module = self
            .app
            .container()
            .getModuleByKey(&self.app.selectedModuleKey());
        if let Some(module) = module {
            let mut matches = module
                .providers()
                .into_iter()
                .chain(module.controllers())
                .filter(|(t, w)| {
                    !w.isDetached()
                        && (Self::stringifyToken(t, &w.name) == name
                            || (matches!(t, InjectionToken::Type(_))
                                && w.name.rsplit("::").next() == Some(name)))
                });
            if let Some((token, _)) = matches.next() {
                if matches.next().is_some() {
                    return Err(format!("ambiguous token {name}; use full name"));
                }
                return Ok(token);
            }
        }
        let mut candidates = std::collections::HashSet::new();
        let quoted = format!("\"{name}\"");
        for module in self.app.container().getModules().values() {
            if module.name() == "InternalCoreModule" {
                continue;
            }
            for (token, wrapper) in module.providers().into_iter().chain(module.controllers()) {
                if wrapper.isDetached() || &token == module.metatype() {
                    continue;
                }
                let display = Self::stringifyToken(&token, &wrapper.name);
                if display == name
                    || display == quoted
                    || (matches!(token, InjectionToken::Type(_))
                        && wrapper.name.rsplit("::").next() == Some(name))
                {
                    candidates.insert(token);
                }
            }
        }
        if candidates.len() > 1 {
            return Err(format!(
                "ambiguous token {name}; select a module or use full name"
            ));
        }
        if let Some(token) = candidates.into_iter().next() {
            return Ok(token);
        }
        Err(format!("unknown token {name}"))
    }
    pub fn moduleKey(&self, name: &str) -> Result<String, String> {
        if let Some(ScopeEntry::Module(key)) = self.globalScope.get(name)
            && let Some(module) = self.app.container().getModuleByKey(key)
            && name == format!("{} ({})", module.name(), module.token())
        {
            return Ok(key.clone());
        }
        let mut modules = self
            .app
            .container()
            .getModules()
            .values()
            .into_iter()
            .filter(|m| {
                m.token() == name
                    || m.name() == name
                    || m.name().rsplit("::").next() == Some(name)
                    || name == format!("{} ({})", m.name(), m.token())
            });
        let first = modules
            .next()
            .ok_or_else(|| format!("unknown module {name}"))?;
        if modules.next().is_some() {
            return Err(format!("ambiguous module {name}"));
        }
        Ok(first.token())
    }
    pub fn localOptions(
        &self,
        token: &InjectionToken,
    ) -> Option<crate::injector::module_ref::ModuleRefGetOrResolveOpts> {
        let module = self
            .app
            .container()
            .getModuleByKey(&self.app.selectedModuleKey())?;
        module
            .providers()
            .iter()
            .chain(module.controllers().iter())
            .any(|(t, w)| t == token && !w.isDetached())
            .then_some(crate::injector::module_ref::ModuleRefGetOrResolveOpts {
                strict: true,
                each: false,
            })
    }
    pub fn clearContexts(&mut self) {
        self.contexts.clear();
    }
    pub fn context(&self, name: &str) -> Result<ContextId, String> {
        self.contexts
            .get(name)
            .cloned()
            .ok_or_else(|| format!("unknown context {name}"))
    }
    pub fn registerContext(&mut self, name: impl Into<String>, context: ContextId) {
        self.contexts.insert(name.into(), context);
    }
    pub fn removeContext(&mut self, name: &str) -> Option<ContextId> {
        self.contexts.remove(name)
    }
    pub async fn invoke(&self, name: &str, args: &[String]) -> Result<ReplValue, String> {
        if let Some(name) = name.strip_suffix(".help") {
            if !args.is_empty() {
                return Err("help accessor takes no arguments".into());
            }
            return self
                .nativeFunctions
                .get(name)
                .map(|f| {
                    let d = f.fnDefinition();
                    if d.name == name {
                        ReplValue::Text(f.makeHelpMessage())
                    } else {
                        ReplValue::Text(format!(
                            "{}\nInterface: {}{}\n",
                            d.description, name, d.signature
                        ))
                    }
                })
                .ok_or_else(|| format!("unknown command {name}"));
        }
        self.nativeFunctions
            .get(name)
            .ok_or_else(|| format!("unknown command {name}"))?
            .action(self, args)
            .await
    }
}

#[cfg(test)]
#[test]
fn repl_tokens_and_writer_preserve_type_symbol_and_unicode() {
    assert_eq!(
        ReplContext::stringifyToken(&InjectionToken::named("guest"), "ignored"),
        "\"guest\""
    );
    assert_eq!(
        ReplContext::stringifyToken(&InjectionToken::of::<()>(), "Orders"),
        "Orders"
    );
    assert_eq!(
        ReplContext::stringifyToken(&InjectionToken::Symbol(7), "ignored"),
        "Symbol(7)"
    );
    let mut bytes = Vec::new();
    ReplContext::writeTo(&mut bytes, "đơn hàng\n").unwrap();
    assert_eq!(bytes, "đơn hàng\n".as_bytes());
}
