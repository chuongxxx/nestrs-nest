//! Native counterparts of upstream messages.ts. TypeScript-only failure modes
//! are represented by explicit Rust diagnostic inputs, never by runtime JS reflection.
use crate::injector::{
    injector::InjectorDependencyContext, instance_wrapper::InjectionToken, module::Module,
};
pub const INVALID_MIDDLEWARE_CONFIGURATION: &str =
    "An invalid middleware configuration has been passed inside the module 'configure()' method.";
pub const UNHANDLED_RUNTIME_EXCEPTION: &str = "Unhandled Runtime Exception.";
pub const INVALID_EXCEPTION_FILTER: &str = "Invalid exception filters (@UseFilters()).";
pub const MICROSERVICES_PACKAGE_NOT_FOUND_EXCEPTION: &str =
    "Unable to load @nestjs/microservices package. (Please make sure that it's already installed.)";
fn getInstanceName(name: Option<&str>) -> Option<&str> {
    name.filter(|n| !n.is_empty())
}
fn getDependencyName(
    token: Option<&InjectionToken>,
    fallback: &str,
    disambiguated: bool,
) -> String {
    match token {
        Some(InjectionToken::String(s)) if !s.is_empty() => {
            if disambiguated {
                format!("\"{s}\"")
            } else {
                s.clone()
            }
        }
        Some(InjectionToken::Symbol(id)) => format!("Symbol({id})"),
        Some(token @ InjectionToken::Type(_)) => token
            .reflectedName()
            .map(crate::helpers::messages::shortClassName)
            .unwrap_or(fallback)
            .to_owned(),
        _ => fallback.to_owned(),
    }
}
fn getModuleName(module: Option<&Module>) -> String {
    module
        .map(|m| m.name())
        .filter(|n| !n.is_empty())
        .unwrap_or("current")
        .to_owned()
}
fn stringifyScope(scope: &[&str]) -> String {
    scope.join(" -> ")
}
pub fn UNKNOWN_DEPENDENCIES_MESSAGE(
    ty: &str,
    context: &InjectorDependencyContext,
    module: Option<&Module>,
) -> String {
    let moduleName = getModuleName(module);
    let dependencyName = getDependencyName(context.name.as_ref(), "dependency", true);
    let moduleLabel = if moduleName == "current" {
        "Module"
    } else {
        &moduleName
    };
    let module_hint = if moduleName == "current" {
        String::new()
    } else {
        format!("- Is {moduleName} a valid NestJS module?\n")
    };
    let missing = context
        .index
        .filter(|i| context.dependencies.get(*i).is_none());
    let solution = if let Some(index) = missing {
        format!(
            "\n\nPotential solutions:\n- The dependency at index [{index}] appears to be undefined at runtime\n- Check the NativeInjectable constructor metadata or explicit #[Inject] token.\n\nFor more common dependency resolution issues, see: https://docs.nestjs.com/faq/common-errors"
        )
    } else {
        format!(
            "\n\nPotential solutions:\n{module_hint}- If {dependencyName} is a provider, is it part of the current {moduleLabel}?\n- If {dependencyName} is exported from a separate @Module, is that module imported within {moduleLabel}?\n  @Module({{\n    imports: [ /* the Module containing {dependencyName} */ ]\n  }})\n\nFor more common dependency resolution issues, see: https://docs.nestjs.com/faq/common-errors"
        )
    };
    if let Some(index) = context.index {
        let mut names = context
            .dependencies
            .iter()
            .map(|t| getDependencyName(Some(t), "+", false))
            .collect::<Vec<_>>();
        if names.len() <= index {
            names.resize(index + 1, String::new());
        }
        names[index] = "?".into();
        let moduleName = if missing.is_some() {
            "current"
        } else {
            &moduleName
        };
        let tokenFragment = if missing.is_none() && context.name.is_some() {
            format!(" {dependencyName}")
        } else {
            String::new()
        };
        format!(
            "Nest can't resolve dependencies of the {ty} ({}). Please make sure that the argument{tokenFragment} at index [{index}] is available in the {moduleName} module.{solution}",
            names.join(", ")
        )
    } else {
        format!(
            "Nest can't resolve dependencies of the {ty}. Please make sure that the \"{}\" property is available in the current context.{solution}",
            context.key.as_deref().unwrap_or("dependency")
        )
    }
}
pub fn MISSING_DECORATOR_METADATA_MESSAGE(ty: &str, index: usize) -> String {
    format!(
        "The {ty} has no decorator metadata, so nothing says what to inject as the argument at index [{index}]. Use #[Injectable] and declare the dependency with #[Inject]."
    )
}
pub fn MISSING_HANDLER_METADATA_MESSAGE(ty: &str, methodName: &str) -> String {
    format!(
        "The {ty}.{methodName}() handler has no decorator metadata. Declare the parameter types with the controller macro or explicit handler metadata."
    )
}
pub fn INVALID_ENHANCER_MESSAGE(kind: &str, method: &str, description: &str) -> String {
    format!(
        "The {kind} ({description}) doesn't provide the \"{method}\" method, so it can't run and the handlers it is bound to would run without it.\n\nPotential solutions:\n- Bind the class that implements the {kind} using Di(Type), or provide a compatible native callback."
    )
}
pub fn INVALID_FILTER_MESSAGE(description: &str) -> String {
    format!(
        "The exception filter ({description}) doesn't provide the \"catch\" method, so it is skipped, and the exceptions it was meant to handle get the default response."
    )
}
pub fn INVALID_MIDDLEWARE_MESSAGE(name: &str) -> String {
    format!("The middleware doesn't provide the 'use' method ({name})")
}
pub fn UNDEFINED_FORWARDREF_MESSAGE(scope: &[&str]) -> String {
    format!(
        "Nest cannot create the module instance. Often, this is because of a circular dependency between modules. Use forwardRef() to avoid it.\n\n(Read more: https://docs.nestjs.com/fundamentals/circular-dependency)\nScope [{}]\n",
        stringifyScope(scope)
    )
}
pub fn INVALID_MODULE_MESSAGE(
    parent: &str,
    index: usize,
    scope: &[&str],
    received_value: &str,
    received_type: &str,
) -> String {
    let parent = getInstanceName(Some(parent)).unwrap_or("module");
    let received_value = if received_type == "string" {
        format!("\"{received_value}\"")
    } else {
        received_value.to_owned()
    };
    format!(
        "Nest cannot create the {parent} instance.\nReceived an unexpected value at index [{index}] of the {parent} \"imports\" array.\nThe received value `{received_value}` is of type \"{received_type}\".\n\nScope [{}]",
        stringifyScope(scope)
    )
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvalidClassKind {
    Provider,
    Controller,
    Filter,
}
pub fn USING_INVALID_CLASS_AS_A_MODULE_MESSAGE(
    name: &str,
    scope: &[&str],
    kind: InvalidClassKind,
) -> String {
    let (decorator, destination) = match kind {
        InvalidClassKind::Provider => (
            "Injectable",
            "the \"providers\" array of the importing module",
        ),
        InvalidClassKind::Controller => (
            "Controller",
            "the \"controllers\" array of the importing module",
        ),
        InvalidClassKind::Filter => (
            "Catch",
            "the \"providers\" array (using the APP_FILTER token to apply it globally) or apply it via @UseFilters()",
        ),
    };
    format!(
        "\"{name}\" is decorated with @{decorator}() and cannot appear in the \"imports\" array of a module. Please move \"{name}\" to {destination} instead.\n\nScope [{}]\n",
        stringifyScope(scope)
    )
}
pub fn UNDEFINED_MODULE_MESSAGE(parent: &str, index: usize, scope: &[&str]) -> String {
    let parent = getInstanceName(Some(parent)).unwrap_or("module");
    format!(
        "Nest cannot create the {parent} instance.\nThe module at index [{index}] of the {parent} \"imports\" array is undefined.\n\nPotential causes:\n- A circular dependency between modules. Use forwardRef() to avoid it. Read more: https://docs.nestjs.com/fundamentals/circular-dependency\n- The module at index [{index}] is of type \"undefined\". Check your import statements and the type of the module.\n\nScope [{}]",
        stringifyScope(scope)
    )
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleMetadataKey {
    Providers,
    Controllers,
    Exports,
}
pub fn UNDEFINED_MODULE_ENTRY_MESSAGE(
    parent: &str,
    key: ModuleMetadataKey,
    index: usize,
) -> String {
    let parent = getInstanceName(Some(parent)).unwrap_or("module");
    let (entry, metadata) = match key {
        ModuleMetadataKey::Providers => ("provider", "providers"),
        ModuleMetadataKey::Controllers => ("controller", "controllers"),
        ModuleMetadataKey::Exports => ("export", "exports"),
    };
    format!(
        "Nest cannot create the {parent} instance.\nThe {entry} at index [{index}] of the {parent} \"{metadata}\" array is undefined.\n\nPotential causes:\n- A circular import between files, often through a barrel file (index.ts). Read more: https://docs.nestjs.com/fundamentals/circular-dependency\n- The {entry} at index [{index}] is of type \"undefined\". Check your import statements and the type of the {entry}."
    )
}
pub fn INVALID_PROVIDER_MESSAGE(token: &InjectionToken, module: &str) -> String {
    format!(
        "Nest cannot create the {module} instance.\nThe provider {} in the {module} \"providers\" array does not define a valid \"useClass\", \"useValue\", \"useFactory\" or \"useExisting\" property.\n\nPotential causes:\n- The value of \"useClass\", \"useFactory\" or \"useExisting\" is undefined at runtime, often because of a circular import between files. Check your import statements.\n- None of these properties is set, or the one that is set is null.",
        getDependencyName(Some(token), "provider", true)
    )
}
pub fn UNKNOWN_EXPORT_MESSAGE(token: &str, module: &str) -> String {
    format!(
        "Nest cannot export a provider/module that is not a part of the currently processed module ({module}). Please verify whether the exported {token} is available in this particular context.\n\nPossible Solutions:\n- Is {token} part of the relevant providers/imports within {module}?\n\nFor more common dependency resolution issues, see: https://docs.nestjs.com/faq/common-errors\n"
    )
}
pub fn INVALID_CLASS_MESSAGE(value: &str) -> String {
    format!("ModuleRef cannot instantiate class ({value} is not constructable).")
}
pub fn INVALID_CLASS_SCOPE_MESSAGE(name: Option<&str>) -> String {
    format!(
        "{} is marked as a scoped provider. Request and transient-scoped providers can't be used in combination with \"get()\" method. Please, use \"resolve()\" instead.",
        getInstanceName(name).unwrap_or("This class")
    )
}
pub fn REQUEST_SCOPED_CREATE_MESSAGE(name: &str) -> String {
    format!(
        "{name} depends on a request-scoped provider, so it can't be created without a context id. Please, use \"create(type, contextId)\" instead."
    )
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GlobalEnhancerKind {
    UseClass,
    UseExisting,
    UseFactory,
}
pub fn REQUEST_SCOPED_GLOBAL_ENHANCER_MESSAGE(
    token: &str,
    provider: &str,
    kind: GlobalEnhancerKind,
) -> String {
    let hint = match kind {
        GlobalEnhancerKind::UseClass => {
            "so it would run with its dependencies undefined. Mark the class with #[Injectable(scope=REQUEST)]."
        }
        GlobalEnhancerKind::UseExisting => {
            "so it would never run. Point useExisting at a request-scoped class or use a request-scoped factory."
        }
        GlobalEnhancerKind::UseFactory => {
            "so it would never run. Set scope: REQUEST on the factory provider."
        }
    };
    format!("The {token} provider ({provider}) depends on a request-scoped provider, {hint}")
}
pub fn UNINSTANTIATED_GLOBAL_ENHANCER_MESSAGE(token: &str, provider: &str) -> String {
    format!(
        "The {token} provider ({provider}) was not instantiated, as one of its dependencies was not, so it can't be applied."
    )
}
pub fn UNKNOWN_REQUEST_MAPPING(name: Option<&str>) -> String {
    match getInstanceName(name){Some(name)=>format!("An invalid controller has been detected. \"{name}\" does not have the @Controller() decorator but it is being listed in the \"controllers\" array of some module."),None=>"An invalid controller has been detected. Perhaps, one of your controllers is missing the @Controller() decorator.".into()}
}
pub fn ROUTE_CONFLICT_MESSAGE(messages: &[String]) -> String {
    let mut lines = vec!["Conflicting HTTP routes detected:".to_owned()];
    lines.extend(messages.iter().map(|m| format!("  - {m}")));
    lines.push("Adjust route declarations or relax the 'routeConflictPolicy' option passed to NestFactory.create() to allow the application to start.".into());
    lines.join("\n")
}
pub fn DUPLICATE_ROUTE_MESSAGE(method: &str, path: &str, first: &str, second: &str) -> String {
    format!("Duplicate route: {method} {path} is registered by both {first} and {second}.")
}
pub fn SHADOWED_ROUTE_MESSAGE(
    method: &str,
    shadowed_path: &str,
    shadowed_label: &str,
    winner_path: &str,
    winner_label: &str,
) -> String {
    format!(
        "Route {method} {shadowed_path} ({shadowed_label}) is shadowed by {method} {winner_path} ({winner_label}). The first-registered route will match all matching requests on order-sensitive adapters."
    )
}
