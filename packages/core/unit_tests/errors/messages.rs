use crate::{
    errors::messages::{
        INVALID_MODULE_MESSAGE, INVALID_PROVIDER_MESSAGE, InvalidClassKind, ModuleMetadataKey,
        UNDEFINED_MODULE_ENTRY_MESSAGE, UNDEFINED_MODULE_MESSAGE, UNKNOWN_DEPENDENCIES_MESSAGE,
        UNKNOWN_EXPORT_MESSAGE, USING_INVALID_CLASS_AS_A_MODULE_MESSAGE,
    },
    injector::{injector::InjectorDependencyContext, instance_wrapper::InjectionToken},
};

#[test]
fn dependency_diagnostic_disambiguates_named_tokens_and_keeps_search_context() {
    for (token, label) in [
        (InjectionToken::named("DATABASE_URL"), "\"DATABASE_URL\""),
        (InjectionToken::Symbol(7), "Symbol(7)"),
    ] {
        let context = InjectorDependencyContext {
            key: None,
            name: Some(token.clone()),
            index: Some(1),
            dependencies: vec![InjectionToken::named("CacheService"), token.clone()],
        };
        let message = UNKNOWN_DEPENDENCIES_MESSAGE("UserService", &context, None);
        assert!(
            message.starts_with(
                "Nest can't resolve dependencies of the UserService (CacheService, ?)."
            )
        );
        assert!(message.contains(&format!("argument {label} at index [1]")));
        assert!(message.contains("available in the current module"));
        assert!(message.contains("part of the current Module"));
        assert!(INVALID_PROVIDER_MESSAGE(&token, "AppModule").contains(label));
    }
    let message = UNKNOWN_EXPORT_MESSAGE("UserService", "UsersModule");
    assert!(
        message.contains("UserService part of the relevant providers/imports within UsersModule")
    );
    assert!(message.contains("https://docs.nestjs.com/faq/common-errors"));
}

#[test]
fn module_diagnostics_preserve_scope_indices_values_and_registration_hints() {
    let scope = ["AppModule", "CatsModule"];
    for (value, kind, formatted) in [
        ("null", "null", "null"),
        ("false", "boolean", "false"),
        ("0", "number", "0"),
        ("", "string", "\"\""),
    ] {
        let message = INVALID_MODULE_MESSAGE("CatsModule", 2, &scope, value, kind);
        assert!(message.contains("at index [2] of the CatsModule \"imports\" array"));
        assert!(message.contains(&format!(
            "received value `{formatted}` is of type \"{kind}\""
        )));
        assert!(message.contains("Scope [AppModule -> CatsModule]"));
    }
    let undefined = UNDEFINED_MODULE_MESSAGE("CatsModule", 0, &scope);
    assert!(undefined.contains("module at index [0] of the CatsModule \"imports\" array"));
    assert!(undefined.contains("Scope [AppModule -> CatsModule]"));
    let entry = UNDEFINED_MODULE_ENTRY_MESSAGE("CatsModule", ModuleMetadataKey::Controllers, 3);
    assert!(entry.contains("controller at index [3] of the CatsModule \"controllers\" array"));

    for (kind, decorator, destination) in [
        (
            InvalidClassKind::Controller,
            "@Controller()",
            "\"controllers\"",
        ),
        (InvalidClassKind::Provider, "@Injectable()", "\"providers\""),
        (InvalidClassKind::Filter, "@Catch()", "@UseFilters()"),
    ] {
        let message = USING_INVALID_CLASS_AS_A_MODULE_MESSAGE("Invalid", &scope, kind);
        assert!(message.contains(decorator));
        assert!(message.contains(destination));
        if kind == InvalidClassKind::Filter {
            assert!(message.contains("APP_FILTER"));
        }
    }
}

#[test]
fn diagnostics_match_upstream_messages_and_preserve_error_context() {
    use crate::errors::exceptions::*;
    use crate::injector::module::Module;
    struct UsersService;
    struct UsersModule;
    let scope = ["AppModule", "UsersModule"];
    let mut actual = Vec::new();
    for kind in [
        InvalidClassKind::Provider,
        InvalidClassKind::Controller,
        InvalidClassKind::Filter,
    ] {
        actual.push(InvalidClassModuleException::new("UsersService", &scope, kind).to_string());
    }
    for (value, kind) in [
        ("a\"b", "string"),
        ("null", "null"),
        ("42", "number"),
        ("false", "boolean"),
    ] {
        actual.push(InvalidModuleException::new("UsersModule", 1, &scope, value, kind).to_string());
    }
    let service = InjectionToken::of::<UsersService>();
    let db = InjectionToken::named("DB");
    for token in [&service, &db, &InjectionToken::Symbol(7)] {
        actual.push(InvalidProviderException::new(token, "UsersModule").to_string());
    }
    for name in [Some("UsersService"), None] {
        actual.push(UnknownRequestMappingException::new(name).to_string());
    }
    for name in [Some("UsersService"), None] {
        actual.push(InvalidClassScopeException::new(name).to_string());
    }
    let module = Module::new::<UsersModule>("UsersModule");
    let context = InjectorDependencyContext {
        key: None,
        name: Some(db.clone()),
        index: Some(1),
        dependencies: vec![service.clone(), db],
    };
    let err = UnknownDependenciesException::new(
        "Consumer",
        context,
        Some(&module),
        Some("provider".into()),
    );
    assert_eq!(err.context.index, Some(1));
    assert_eq!(err.metadata.as_deref(), Some("provider"));
    assert_eq!(err.moduleRef.as_deref(), Some(module.id()));
    actual.push(err.to_string());
    let property = InjectorDependencyContext {
        key: Some("field".into()),
        name: Some(service),
        index: None,
        dependencies: vec![],
    };
    actual.push(UndefinedDependencyException::new("Consumer", &property, None).to_string());
    let expected: Vec<String> =
        serde_json::from_str(include_str!("messages-v12.6.3.json")).unwrap();
    assert_eq!(actual.len(), expected.len());
    for (i, (left, right)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(left, &right, "case {i}");
    }
}

#[test]
fn runtime_errors_preserve_optional_context_and_route_order() {
    use crate::errors::{
        exceptions::*,
        messages::{DUPLICATE_ROUTE_MESSAGE, SHADOWED_ROUTE_MESSAGE},
    };
    assert_eq!(RuntimeException::default().what(), "");
    assert_eq!(RuntimeException::new("oops").what(), "oops");
    assert!(
        CircularDependencyException::new(Some("Auth"))
            .to_string()
            .starts_with("A circular dependency has been detected inside Auth.")
    );
    assert_eq!(
        CircularDependencyException::new(Some("")).to_string(),
        CircularDependencyException::new(None).to_string()
    );
    assert_eq!(
        InvalidClassException::new("42").to_string(),
        "ModuleRef cannot instantiate class (42 is not constructable)."
    );
    assert_eq!(
        InvalidExceptionFilterException::new().to_string(),
        "Invalid exception filters (@UseFilters())."
    );
    let base = InvalidMiddlewareConfigurationException::new(None).to_string();
    assert_eq!(
        InvalidMiddlewareConfigurationException::new(Some("")).to_string(),
        base
    );
    assert_eq!(
        InvalidMiddlewareConfigurationException::new(Some("why")).to_string(),
        format!("{base} why")
    );
    assert_eq!(
        InvalidMiddlewareException::new("Trim").to_string(),
        "The middleware doesn't provide the 'use' method (Trim)"
    );
    assert!(
        RequestScopedCreateException::new("Cart")
            .to_string()
            .contains("create(type, contextId)")
    );
    let scope = ["App", "Orders"];
    assert!(
        UndefinedForwardRefException::new(&scope)
            .to_string()
            .contains("Scope [App -> Orders]")
    );
    assert!(
        UndefinedModuleException::new("Orders", 3, &scope)
            .to_string()
            .contains("index [3]")
    );
    assert!(
        UndefinedModuleEntryException::new("Orders", ModuleMetadataKey::Controllers, 2)
            .to_string()
            .contains("controllers")
    );
    assert!(
        UninstantiatedGlobalEnhancerException::new("APP_GUARD", "Auth")
            .to_string()
            .contains("APP_GUARD provider (Auth) was not instantiated")
    );
    assert_eq!(
        UnknownElementException::new(Some("")).to_string(),
        UnknownElementException::new(None).to_string()
    );
    assert!(
        UnknownExportException::new("Port", "Orders")
            .to_string()
            .contains("Port")
    );
    assert!(
        UnknownModuleException::new(Some("Orders"))
            .to_string()
            .contains(r#"("Orders" does not exist"#)
    );
    let duplicate = DUPLICATE_ROUTE_MESSAGE("GET", "/x", "A", "B");
    let shadowed = SHADOWED_ROUTE_MESSAGE("GET", "/x", "A", "/:id", "C");
    let text = RouteConflictException::new(&[duplicate, shadowed]).to_string();
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 4);
    assert_eq!(
        lines[1],
        "  - Duplicate route: GET /x is registered by both A and B."
    );
    assert!(lines[2].starts_with("  - Route GET /x (A) is shadowed by GET /:id (C)."));
    assert!(lines[3].contains("routeConflictPolicy"));
}
