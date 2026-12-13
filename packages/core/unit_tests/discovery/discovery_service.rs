use crate::{
    NestFactory, NestFactoryOptions,
    discovery::{
        DiscoveryModule, DiscoveryService,
        discovery_service::{DiscoveryOptions, FilterByInclude, FilterByMetadataKey},
    },
    injector::{
        instance_wrapper::{InjectionToken, Instance, NativeConstructor, Scope},
        module::ProviderRegistration,
    },
    interfaces::{ModuleDefinition, ModuleMetadata, NativeProvider},
    services::{
        Reflector,
        reflector_service::{MetadataTarget, MetadataValue},
    },
    unit_tests::support::executor::block_on,
};
use std::sync::Arc;
#[derive(Default)]
struct Root;
struct Worker;
struct Controller;
fn provider<T: Send + Sync + 'static>(name: &str, f: fn() -> T) -> NativeProvider {
    NativeProvider::new(ProviderRegistration::class::<T>(name, Scope::DEFAULT, None))
        .with_constructor(NativeConstructor::sync(vec![], move |_| {
            Ok(Arc::new(f()) as Instance)
        }))
}
#[test]
fn module_discovery_and_metadata_filter() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports.push(DiscoveryModule::definition());
    root.providers.push(provider("Worker", || Worker));
    root.controllers.push(provider("Controller", || Controller));
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        NestFactoryOptions::default(),
    ))
    .unwrap();
    let reflector = app
        .get(&InjectionToken::of::<Reflector>(), Default::default())
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Reflector>()
        .unwrap();
    let discovery = app
        .get(
            &InjectionToken::of::<DiscoveryService>(),
            Default::default(),
        )
        .unwrap()
        .one()
        .unwrap()
        .downcast::<DiscoveryService>()
        .unwrap();
    let decorator = DiscoveryService::createDecorator();
    let value = MetadataValue::String("job".into());
    decorator.apply(
        &reflector,
        MetadataTarget::class::<Worker>(),
        Some(value.clone()),
    );
    decorator.apply(
        &reflector,
        MetadataTarget::class::<Controller>(),
        Some(MetadataValue::Bool(true)),
    );
    let filtered = DiscoveryOptions::Metadata(FilterByMetadataKey {
        metadataKey: decorator.KEY.clone(),
    });
    let providers = discovery.getProviders(filtered.clone(), None);
    assert_eq!(providers.len(), 1);
    assert_eq!(
        discovery.getMetadataByDecorator(&decorator, &providers[0], None),
        Some(value)
    );
    assert_eq!(discovery.getControllers(filtered, None).len(), 1);
    let include = DiscoveryOptions::Include(FilterByInclude {
        include: vec![InjectionToken::of::<Root>()],
    });
    assert_eq!(discovery.getControllers(include, None).len(), 1);
    let absent = DiscoveryOptions::Include(FilterByInclude { include: vec![InjectionToken::of::<Worker>()] });
    assert!(discovery.getControllers(absent, None).is_empty());
    let repeated = DiscoveryOptions::Include(FilterByInclude { include: vec![InjectionToken::of::<Root>(); 2] });
    assert_eq!(discovery.getControllers(repeated, None).len(), 1);
}

#[test]
fn explicit_discovery_modules_must_be_live_and_unique() {
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.providers.push(provider("Worker", || Worker));
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        Default::default(),
    ))
    .unwrap();
    let module = app
        .container()
        .getModuleByKey(&app.selectedModuleKey())
        .unwrap();
    let reflector = app
        .get(&InjectionToken::of::<Reflector>(), Default::default())
        .unwrap()
        .one()
        .unwrap()
        .downcast::<Reflector>()
        .unwrap();
    let discovery = DiscoveryService::new(&app.container().getModules(), reflector);
    let explicit = [module.clone(), module.clone()];
    assert_eq!(
        discovery
            .getProviders(DiscoveryOptions::All, Some(&explicit))
            .iter()
            .filter(|w| w.token == InjectionToken::of::<Worker>())
            .count(),
        1
    );
    app.container().removeModules(&[module]);
    assert!(
        discovery
            .getProviders(DiscoveryOptions::All, Some(&explicit))
            .is_empty()
    );
    block_on(app.close(None)).unwrap();
}

#[test]
fn declared_metadata_is_discoverable_without_runtime_decorator_registration() {
    use crate::interfaces::module_definition_interface::NativeMetadataEntry;
    let key = "native-declared-discovery";
    let mut root = ModuleMetadata::new::<Root>("Root");
    root.imports.push(DiscoveryModule::definition());
    root.providers.push(
        provider("Worker", || Worker).with_metadata(vec![NativeMetadataEntry {
            key: key.into(),
            method: None,
            value: MetadataValue::Bool(true),
        }]),
    );
    root.controllers
        .push(
            provider("Controller", || Controller).with_metadata(vec![NativeMetadataEntry {
                key: key.into(),
                method: None,
                value: MetadataValue::Bool(false),
            }]),
        );
    let app = block_on(NestFactory::createApplicationContext(
        &ModuleDefinition::static_module(root),
        Default::default(),
    ))
    .unwrap();
    let service = app
        .get(
            &InjectionToken::of::<DiscoveryService>(),
            Default::default(),
        )
        .unwrap()
        .one()
        .unwrap()
        .downcast::<DiscoveryService>()
        .unwrap();
    let opts = DiscoveryOptions::Metadata(FilterByMetadataKey {
        metadataKey: key.into(),
    });
    assert_eq!(
        service.getProviders(opts.clone(), None)[0].token,
        InjectionToken::of::<Worker>()
    );
    assert_eq!(
        service.getControllers(opts, None)[0].token,
        InjectionToken::of::<Controller>()
    );
    block_on(app.close(None)).unwrap();
}
