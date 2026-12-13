use crate::{
    Controller, Module, NestFactory, NestFactoryOptions,
    adapters::{HttpRequest, HttpValue, MemoryHttpAdapter},
    guards::guards_consumer::Guard,
    injector::{
        instance_wrapper::{
            DependencySpec, InjectionToken, Instance, NativeConstructor, Provider, Scope,
        },
        module::ProviderRegistration,
    },
    interfaces::{NativeModule, NativeProvider},
    unit_tests::support::executor::block_on,
};
use std::sync::Arc;
fn scoped_guard() -> NativeProvider {
    NativeProvider::new(ProviderRegistration::class::<Guard>(
        "guard",
        Scope::REQUEST,
        None,
    ))
    .with_constructor(NativeConstructor::sync(
        vec![DependencySpec::required(InjectionToken::named("REQUEST"))],
        |args| {
            let request = args[0].clone().unwrap().downcast::<HttpRequest>().unwrap();
            let guard: Guard = Arc::new(move |ctx| {
                let request = request.clone();
                Box::pin(async move {
                    let actual = ctx
                        .switchToHttp()
                        .getRequest()
                        .unwrap()
                        .clone()
                        .downcast::<HttpRequest>()
                        .unwrap();
                    assert!(Arc::ptr_eq(&actual, &request));
                    Ok(request.header("x-allow") == Some("yes"))
                })
            });
            Ok(Arc::new(guard) as Instance)
        },
    ))
}
fn alias() -> NativeProvider {
    NativeProvider::new(ProviderRegistration::custom(
        InjectionToken::named(crate::APP_GUARD),
        "global-alias",
        Provider::Existing(InjectionToken::of::<Guard>()),
    ))
}
#[derive(Default)]
struct Handler;
#[Controller("scope")]
impl Handler {
    #[Get]
    fn handle(&self) -> String {
        "ok".into()
    }
}
#[Module(custom_providers=[alias(),scoped_guard()],controllers=[Handler])]
#[derive(Default)]
struct Local;
#[Module(custom_providers=[scoped_guard()],exports=[Guard])]
#[derive(Default)]
struct Imported;
#[Module(imports=[Imported],custom_providers=[alias()],controllers=[Handler])]
#[derive(Default)]
struct Root;
fn verify_alias_scope<M: NativeModule>() {
    let app = block_on(NestFactory::create(
        &M::definition(),
        NestFactoryOptions {
            workers: 4,
            ..Default::default()
        },
        Arc::new(MemoryHttpAdapter),
    ))
    .unwrap();
    assert!(app.getConfig().getGlobalGuards().is_empty());
    assert_eq!(app.getConfig().getGlobalRequestGuards().len(), 1);
    assert_eq!(
        block_on(app.dispatch(HttpRequest::new("GET", "/scope")))
            .unwrap()
            .status,
        Some(403)
    );
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let app = &app;
            scope.spawn(move || {
                let mut req = HttpRequest::new("GET", "/scope");
                req.setHeader("x-allow", "yes");
                let response = block_on(app.dispatch(req)).unwrap();
                assert_eq!(response.status, Some(200));
                assert_eq!(
                    response.body.unwrap().downcast_ref::<HttpValue>(),
                    Some(&HttpValue::from("ok"))
                );
            });
        }
    });
    block_on(app.close()).unwrap();
}
#[test]
fn global_alias_scope_is_inferred_when_class_declared_after_alias() {
    verify_alias_scope::<Local>();
}
#[test]
fn global_alias_scope_is_inferred_from_visible_imported_class() {
    verify_alias_scope::<Root>();
}

#[test]
fn scanner_registers_nested_imports_depth_first_and_deduplicates_diamonds() {
    use crate::interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata};
    #[derive(Default)]
    struct Root;
    #[derive(Default)]
    struct Left;
    #[derive(Default)]
    struct Shared;
    #[derive(Default)]
    struct Right;
    let shared = ModuleDefinition::static_module(ModuleMetadata::new::<Shared>("Shared"));
    let mut left = ModuleMetadata::new::<Left>("Left");
    left.imports.push(shared.clone());
    let mut right = ModuleMetadata::new::<Right>("Right");
    right.imports.push(shared);
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports = vec![
        ModuleDefinition::static_module(left),
        ModuleDefinition::static_module(right),
    ];
    let root = ModuleDefinition::static_module(root);
    let container = Arc::new(crate::injector::container::NestContainer::default());
    let scanner = crate::scanner::DependenciesScanner::new(container.clone());
    let modules = block_on(scanner.scanForModules(&root, &[])).unwrap();
    assert_eq!(
        modules.iter().map(|m| m.name()).collect::<Vec<_>>(),
        ["Root", "Left", "Shared", "Right"]
    );
    assert_eq!(
        container
            .getModules()
            .values()
            .iter()
            .map(|m| m.name())
            .collect::<Vec<_>>(),
        ["Root", "Left", "Shared", "Right"]
    );
    block_on(scanner.scanModulesForDependencies(&modules, &[])).unwrap();
    scanner.insertController(NativeProvider::new(ProviderRegistration::class::<Handler>(
        "Handler", Scope::DEFAULT, None,
    )), &modules[0].token()).unwrap();
    assert_eq!(modules[0].controllers()[0].0, InjectionToken::of::<Handler>());
    assert!(modules[1].controllers().is_empty());
    assert!(scanner.isCustomProvider(&alias()));
    assert!(!scanner.isCustomProvider(&scoped_guard()));
    assert!(!scanner.isDynamicModule(&root));
    assert!(scanner.isDynamicModule(&ModuleDefinition::dynamic_module(ModuleMetadata::new::<Root>("Root"))));
    scanner.calculateModulesDistance(&modules[0]);
    assert_eq!(modules.iter().map(|m| m.distance()).collect::<Vec<_>>(), [1,2,3,2]);
    assert!(Arc::ptr_eq(
        &modules[1].imports()[0],
        &modules[3].imports()[0]
    ));
}

#[test]
fn scanner_override_preserves_original_token_and_uses_replacement_dependencies() {
    use crate::injector::container::NestContainer;
    use crate::interfaces::module_definition_interface::{
        ForwardReference, ModuleDefinition, ModuleMetadata,
    };
    use crate::interfaces::module_override_interface::ModuleOverride;
    #[derive(Default)]
    struct Root;
    #[derive(Default)]
    struct Original;
    #[derive(Default)]
    struct Replacement;
    #[derive(Default)]
    struct Dependency;
    let c = Arc::new(NestContainer::default());
    let compiler = c.getModuleCompiler();
    let original_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let replacement_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let original = ModuleDefinition::Forward(ForwardReference::new({
        let count = original_calls.clone();
        move || {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ModuleDefinition::dynamic_module(ModuleMetadata::new::<
                Original,
            >("Original")))
        }
    }));
    let replacement = ModuleDefinition::Forward(ForwardReference::new({
        let count = replacement_calls.clone();
        move || {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut md = ModuleMetadata::new::<Replacement>("Replacement");
            md.imports
                .push(ModuleDefinition::static_module(ModuleMetadata::new::<
                    Dependency,
                >(
                    "Dependency"
                )));
            md.providers.push(NativeProvider::value(
                InjectionToken::named("replacement-value"),
                "replacement-value",
                Arc::new(42u32),
            ));
            Ok(ModuleDefinition::dynamic_module(md))
        }
    }));
    let original_token = block_on(compiler.compile(&original)).unwrap().token;
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports = vec![original.clone(), original.clone()];
    let root = ModuleDefinition::static_module(root);
    let overrides = [ModuleOverride {
        moduleToReplace: original,
        newModule: replacement,
    }];
    let scanner = crate::scanner::DependenciesScanner::new(c.clone());
    let modules = block_on(scanner.scanForModules(&root, &overrides)).unwrap();
    block_on(scanner.scanModulesForDependencies(&modules, &overrides)).unwrap();
    assert_eq!(
        modules.iter().map(|m| m.name()).collect::<Vec<_>>(),
        ["Root", "Replacement", "Dependency"]
    );
    let replaced = c.getModuleByKey(&original_token).unwrap();
    assert_eq!(replaced.metatype(), &InjectionToken::of::<Replacement>());
    assert!(Arc::ptr_eq(&replaced, &modules[0].imports()[0]));
    assert_eq!(modules[0].imports().len(), 1);
    assert!(replaced.hasProvider(&InjectionToken::named("replacement-value")));
    assert_eq!(original_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        replacement_calls.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[test]
fn scanner_depth_first_order_drives_non_strict_provider_lookup() {
    use crate::injector::{
        container::NestContainer,
        module_ref::{ModuleRef, ModuleRefGetOrResolveOpts},
    };
    use crate::interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata};
    #[derive(Default)]
    struct Root;
    #[derive(Default)]
    struct Left;
    #[derive(Default)]
    struct Leaf;
    #[derive(Default)]
    struct Right;
    let token = InjectionToken::named("duplicate");
    let mut leaf = ModuleMetadata::new::<Leaf>("Leaf");
    leaf.providers.push(NativeProvider::value(
        token.clone(),
        "duplicate",
        Arc::new(1u32),
    ));
    let mut left = ModuleMetadata::new::<Left>("Left");
    left.imports.push(ModuleDefinition::static_module(leaf));
    let mut right = ModuleMetadata::new::<Right>("Right");
    right.providers.push(NativeProvider::value(
        token.clone(),
        "duplicate",
        Arc::new(2u32),
    ));
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports = vec![
        ModuleDefinition::static_module(left),
        ModuleDefinition::static_module(right),
    ];
    let c = Arc::new(NestContainer::default());
    let scanner = crate::scanner::DependenciesScanner::new(c.clone());
    let modules =
        block_on(scanner.scanForModules(&ModuleDefinition::static_module(root), &[])).unwrap();
    block_on(scanner.scanModulesForDependencies(&modules, &[])).unwrap();
    let reference = ModuleRef::new(&c, &modules[0]);
    let found = reference
        .get(
            &token,
            ModuleRefGetOrResolveOpts {
                strict: false,
                each: false,
            },
        )
        .unwrap()
        .one()
        .unwrap();
    assert_eq!(*found.downcast::<u32>().unwrap(), 2);
    assert!(reference.get(&token, Default::default()).is_err());
    let all = reference
        .get(
            &token,
            ModuleRefGetOrResolveOpts {
                strict: false,
                each: true,
            },
        )
        .unwrap()
        .each();
    assert_eq!(
        all.into_iter()
            .map(|v| *v.downcast::<u32>().unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
}

#[test]
fn bootstrap_failed_export_rolls_back_new_modules_and_can_retry() {
    use crate::interfaces::{ModuleDefinition, ModuleMetadata};
    #[derive(Default)]
    struct Candidate;
    let container = Arc::new(crate::injector::container::NestContainer::default());
    let scanner = crate::scanner::DependenciesScanner::new(container.clone());
    let mut broken = ModuleMetadata::new::<Candidate>("Candidate");
    broken.exports.push(InjectionToken::named("missing-export"));
    assert!(block_on(scanner.scan(&ModuleDefinition::static_module(broken), &[])).is_err());
    assert!(container.getModules().values().is_empty());
    assert!(container.getInternalCoreModuleRef().is_none());
    assert!(!scanner.hasApplicationProviders());
    let fixed = ModuleDefinition::static_module(ModuleMetadata::new::<Candidate>("Candidate"));
    assert_eq!(
        block_on(scanner.scan(&fixed, &[])).unwrap().name(),
        "Candidate"
    );
}

#[test]
fn repeated_app_provider_batches_have_distinct_generated_tokens() {
    use crate::{
        injector::container::NestContainer,
        interfaces::{ModuleDefinition, ModuleMetadata},
    };
    #[derive(Default)]
    struct Root;
    let container = Arc::new(NestContainer::default());
    let scanner = crate::scanner::DependenciesScanner::new(container.clone());
    let module = block_on(scanner.scan(
        &ModuleDefinition::static_module(ModuleMetadata::new::<Root>("Root")),
        &[],
    ))
    .unwrap();
    let provider = || {
        let guard: Guard = Arc::new(|_| Box::pin(async { Ok(true) }));
        NativeProvider::value(
            InjectionToken::named(crate::APP_GUARD),
            "guard",
            Arc::new(guard),
        )
    };
    let first = scanner.insertProvider(provider(), &module.token()).unwrap();
    scanner.applyApplicationProviders().unwrap();
    let second = scanner.insertProvider(provider(), &module.token()).unwrap();
    scanner.applyApplicationProviders().unwrap();
    assert_ne!(first, second);
    assert!(module.hasProvider(&first) && module.hasProvider(&second));
    assert_eq!(container.applicationConfig().getGlobalGuards().len(), 2);
}

#[test]
fn scanning_ready_module_does_not_replace_bootstrapped_provider_generation() {
    #[derive(Default)]
    struct ReadyRoot;
    let mut metadata = crate::interfaces::ModuleMetadata::new::<ReadyRoot>("ReadyRoot");
    let key = crate::injector::instance_wrapper::InjectionToken::named("ready-value");
    metadata
        .providers
        .push(crate::interfaces::NativeProvider::value(
            key.clone(),
            "ready-value",
            std::sync::Arc::new(17u32),
        ));
    let def = crate::interfaces::ModuleDefinition::static_module(metadata);
    let app = block_on(crate::NestFactory::createApplicationContext(
        &def,
        Default::default(),
    ))
    .unwrap();
    let module = app
        .container()
        .getModuleByKey(&app.selectedModuleKey())
        .unwrap();
    let old = module.getProviderByKey(&key).unwrap();
    let scanner = crate::scanner::DependenciesScanner::new(app.container().clone());
    let same = block_on(scanner.scan(&def, &[])).unwrap();
    assert!(std::sync::Arc::ptr_eq(&module, &same));
    assert!(std::sync::Arc::ptr_eq(
        &old,
        &same.getProviderByKey(&key).unwrap()
    ));
    assert!(!old.isDetached());
}

#[test]
fn scanner_rejects_class_watermarks_before_publication() {
    use crate::{injector::NestContainer, scanner::DependenciesScanner, interfaces::{ModuleDefinition, ModuleMetadata}};
    use nest_common::constants::*;
    for (key, label) in [(INJECTABLE_WATERMARK, "@Injectable"), (CONTROLLER_WATERMARK, "@Controller"), (CATCH_WATERMARK, "@Catch")] {
        let container = Arc::new(NestContainer::default());
        let scanner = DependenciesScanner::new(container.clone());
        let mut m = ModuleMetadata::new::<u32>("BadImport");
        m.module.metadata.push(nest_common::NativeMetadataEntry {
            key: key.into(), method: None, value: nest_common::MetadataValue::Bool(true),
        });
        let error = block_on(scanner.insertModule(&ModuleDefinition::static_module(m))).err().unwrap();
        assert!(error.contains(label) && error.contains("BadImport"));
        assert!(container.getModules().is_empty());
    }
}

#[test]
fn deep_hash_override_matches_dynamic_registration_identity() {
    use crate::injector::container::{ContextOptions, NestContainer};
    use crate::interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata};
    use crate::interfaces::module_override_interface::ModuleOverride;
    let c = Arc::new(NestContainer::new(None, ContextOptions {
        deepHash: true, ..Default::default()
    }));
    let def = || ModuleDefinition::dynamic_module(ModuleMetadata::new::<u8>("Original"));
    let a = def();
    let b = def();
    let keys = c.getModuleCompiler();
    assert_eq!(block_on(keys.compile(&a)).unwrap().token, block_on(keys.compile(&b)).unwrap().token);
    let overrides = [ModuleOverride {
        moduleToReplace: b,
        newModule: ModuleDefinition::static_module(ModuleMetadata::new::<u16>("Replacement")),
    }];
    let scanner = crate::scanner::DependenciesScanner::new(c);
    let found = block_on(scanner.scanForModules(&a, &overrides)).unwrap();
    assert_eq!(found[0].name(), "Original");
}
