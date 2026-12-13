use crate::unit_tests::support::executor::block_on;
use crate::{
    NestFactory, NestFactoryOptions,
    injector::instance_wrapper::InjectionToken,
    inspector::{
        GraphInspector,
        interfaces::{edge_interface::*, node_interface::*},
        serialized_graph::SerializedGraphStatus,
    },
    interfaces::module_definition_interface::NativeModule,
};
use std::sync::Arc;
#[derive(Default)]
#[crate::Injectable]
struct Dep;
struct Service {
    dep: Arc<Dep>,
}
#[crate::Injectable]
impl Service {
    #[Inject]
    fn new(dep: Arc<Dep>) -> Self {
        Self { dep }
    }
}
#[crate::Module(providers=[Dep,Service])]
#[derive(Default)]
struct Root;
#[test]
fn inspected_constructor_edges_match_real_instances() {
    let mut opt = NestFactoryOptions::default();
    opt.context.snapshot = true;
    let app = block_on(NestFactory::createApplicationContext(
        &Root::definition(),
        opt,
    ))
    .unwrap();
    let graph = app.container().serializedGraph();
    let snapshot = graph.toJSON();
    let source = snapshot
        .nodes
        .values()
        .find(|n| matches!(&n.metadata,NodeMetadata::Class(m) if m.token==InjectionToken::of::<Service>()))
        .unwrap();
    let target = snapshot.nodes.values().find(|n| matches!(&n.metadata,NodeMetadata::Class(m) if m.token==InjectionToken::of::<Dep>())).unwrap();
    assert!(snapshot.edges.values().any(|e|e.source==source.id&&e.target==target.id&&matches!(&e.metadata,EdgeMetadata::ClassToClass(m) if m.injectionType==InjectionType::Constructor)));
    assert!(
        matches!(&source.metadata,NodeMetadata::Class(m) if m.token==InjectionToken::of::<Service>())
    );
    let service = app
        .get(&InjectionToken::of::<Service>(), Default::default())
        .unwrap();
    let _ = &service;
    let service = match service {
        crate::injector::abstract_instance_resolver::InstanceResult::One(v) => {
            v.downcast::<Service>().unwrap()
        }
        _ => panic!("not single"),
    };
    let _ = &service.dep;
    assert_eq!(snapshot.status, SerializedGraphStatus::Complete);
    GraphInspector::new(app.container().clone()).inspectModules(None);
    assert_eq!(graph.toJSON().edges.len(), snapshot.edges.len());
}
#[test]
fn snapshot_disabled_does_not_collect_graph() {
    let app = block_on(NestFactory::createApplicationContext(
        &Root::definition(),
        NestFactoryOptions::default(),
    ))
    .unwrap();
    assert!(app.container().serializedGraph().toJSON().nodes.is_empty());
}

#[test]
fn graph_cache_module_edges_and_entrypoint_identity_match_live_wrappers() {
    use crate::inspector::interfaces::{
        enhancer_metadata_cache_entry_interface::EnhancerMetadataCacheEntry,
        entrypoint_interface::Entrypoint, extras_interface::OrphanedEnhancerDefinition,
    };
    let app = block_on(NestFactory::createApplicationContext(
        &Root::definition(),
        NestFactoryOptions::embedded(),
    ))
    .unwrap();
    let container = app.container();
    let root = container.getModuleByKey(&app.selectedModuleKey()).unwrap();
    let source = root
        .getProviderByKey(&InjectionToken::of::<Service>())
        .unwrap();
    let target = root.getProviderByKey(&InjectionToken::of::<Dep>()).unwrap();
    let inspector = GraphInspector::new(container.clone());
    inspector.insertEnhancerMetadataCache(EnhancerMetadataCacheEntry {
        targetNodeId: Some(source.id().into()),
        moduleToken: root.token(),
        classRef: source.token.clone(),
        methodKey: Some("show".into()),
        enhancerRef: None,
        enhancerInstanceWrapper: Some(target.clone()),
        subtype: "guard".into(),
    });
    inspector.tryInspectModules(None).unwrap();
    let graph = container.serializedGraph();
    let snapshot = graph.toJSON();
    assert!(
        matches!(&snapshot.nodes[root.id()].metadata, NodeMetadata::Module(m) if !m.internal && !m.global)
    );
    assert!(snapshot.edges.values().any(|e| e.source == source.id() && e.target == target.id() &&
        matches!(&e.metadata, EdgeMetadata::ClassToClass(m) if m.injectionType == InjectionType::Decorator)));
    for import in root.imports() {
        assert!(snapshot.edges.values().any(|e| e.source == root.id() && e.target == import.id() &&
            matches!(&e.metadata, EdgeMetadata::ModuleToModule(m) if m.common.targetModuleName == import.name())));
    }
    inspector.insertAttachedEnhancer(&target);
    inspector.insertOrphanedEnhancer(OrphanedEnhancerDefinition {
        subtype: "guard".into(),
        r#ref: String::new(),
    });
    for key in ["first", "second"] {
        inspector.insertEntrypointDefinition(
            Entrypoint {
                id: Some("discard".into()),
                kind: "http".into(),
                methodName: "show".into(),
                className: "Service".into(),
                classNodeId: source.id().into(),
                key: key.into(),
                metadata: nest_common::HttpValue::Null,
            },
            source.id(),
        );
    }
    let current = graph.toJSON();
    let entries = &current.entrypoints[source.id()];
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].id, Some(format!("{}_show", source.id())));
    assert_eq!(entries[1].key, "second");
    assert_eq!(
        current.extras.orphanedEnhancers.last().unwrap().r#ref,
        "Object"
    );
    assert_eq!(
        current.extras.attachedEnhancers.last().unwrap().nodeId,
        target.id()
    );
    assert!(
        matches!(graph.getNodeById(target.id()).unwrap().metadata, NodeMetadata::Class(m) if m.global)
    );
    assert!(snapshot.entrypoints.get(source.id()).is_none());
}
