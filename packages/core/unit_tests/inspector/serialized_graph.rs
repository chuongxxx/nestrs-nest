use crate::injector::instance_wrapper::{InjectionToken, Scope};
use crate::inspector::{
    SerializedGraph,
    interfaces::{edge_interface::*, node_interface::*},
};
use std::sync::Arc;
fn node(id: &str, token: InjectionToken) -> Node {
    Node {
        id: id.into(),
        label: id.into(),
        parent: Some("module".into()),
        metadata: NodeMetadata::Class(Box::new(ClassNode {
            kind: "provider".into(),
            sourceModuleName: "Module".into(),
            durable: false,
            is_static: true,
            transient: false,
            exported: true,
            scope: Scope::DEFAULT,
            token,
            subtype: None,
            initTime: None,
            global: false,
            internal: false,
            enhancers: vec![],
        })),
    }
}
fn edge() -> Edge {
    Edge {
        id: String::new(),
        source: "a".into(),
        target: "b".into(),
        metadata: EdgeMetadata::ClassToClass(Box::new(ClassToClassEdgeMetadata {
            common: CommonEdgeMetadata {
                sourceModuleName: "Module".into(),
                targetModuleName: "Module".into(),
            },
            sourceClassName: "A".into(),
            targetClassName: "B".into(),
            sourceClassToken: InjectionToken::named("A"),
            targetClassToken: InjectionToken::named("HttpAdapterHost"),
            injectionType: InjectionType::Constructor,
            keyOrIndex: Some(KeyOrIndex::Index(0)),
            internal: false,
        })),
    }
}
#[test]
fn internal_provider_and_edge_metadata() {
    let g = SerializedGraph::new();
    let n = g.insertNode(node("b", InjectionToken::named("HttpAdapterHost")));
    assert!(matches!(n.metadata,NodeMetadata::Class(m) if m.internal));
    let e = g.insertEdge(edge());
    assert!(matches!(e.metadata,EdgeMetadata::ClassToClass(m) if m.internal));
    assert!(g.toString().contains("\"class-to-class\""));
}
#[test]
fn duplicate_node_preserves_original_and_edge_ids_unique() {
    let g = SerializedGraph::new();
    g.insertNode(node("a", InjectionToken::named("first")));
    g.insertNode(node("a", InjectionToken::named("second")));
    assert!(
        matches!(g.getNodeById("a").unwrap().metadata,NodeMetadata::Class(m) if m.token==InjectionToken::named("first"))
    );
    let a = g.insertEdge(edge());
    let b = g.insertEdge(edge());
    assert_ne!(a.id, b.id);
    assert_eq!(g.toJSON().edges.len(), 2);
}
#[test]
fn concurrent_graph_insertion_is_lossless() {
    let g = Arc::new(SerializedGraph::new());
    std::thread::scope(|s| {
        for i in 0..8 {
            let g = g.clone();
            s.spawn(move || {
                for j in 0..20 {
                    g.insertNode(node(&format!("{i}-{j}"), InjectionToken::named("provider")));
                    g.insertEdge(edge());
                }
            });
        }
    });
    let s = g.toJSON();
    assert_eq!(s.nodes.len(), 160);
    assert_eq!(s.edges.len(), 160);
}
#[test]
fn attached_enhancer_sets_global() {
    let g = SerializedGraph::new();
    g.insertNode(node("a", InjectionToken::named("a")));
    g.insertAttachedEnhancer("a");
    assert!(matches!(g.getNodeById("a").unwrap().metadata,NodeMetadata::Class(m) if m.global));
    assert_eq!(g.toJSON().extras.attachedEnhancers.len(), 1);
}

#[test]
fn publish_prunes_removed_node_extras_and_entrypoints() {
    use crate::adapters::HttpValue;
    use crate::inspector::interfaces::entrypoint_interface::Entrypoint;
    let graph = SerializedGraph::new();
    for id in ["parent", "keep", "remove"] {
        graph.insertNode(node(id, InjectionToken::named(id)));
    }
    for id in ["keep", "remove"] {
        graph.insertAttachedEnhancer(id);
        graph.insertEntrypoint(
            Entrypoint {
                id: None,
                kind: "http".into(),
                methodName: "get".into(),
                className: id.into(),
                classNodeId: id.into(),
                key: id.into(),
                metadata: HttpValue::Null,
            },
            "parent",
        );
    }
    let mut snapshot = graph.toJSON();
    snapshot.nodes.remove("remove");
    graph.publish(snapshot);
    let snapshot = graph.toJSON();
    assert_eq!(snapshot.extras.attachedEnhancers.len(), 1);
    assert_eq!(snapshot.extras.attachedEnhancers[0].nodeId, "keep");
    assert_eq!(snapshot.entrypoints["parent"].len(), 1);
}

#[test]
fn published_graph_removes_dangling_edges() {
    let g = SerializedGraph::new();
    g.insertNode(node("a", InjectionToken::named("A")));
    g.insertNode(node("b", InjectionToken::named("B")));
    g.insertEdge(edge());
    let mut state = g.toJSON();
    state.nodes.remove("b");
    g.publish(state);
    assert!(g.toJSON().edges.is_empty());
    assert!(g.getNodeById("a").is_some());
}

#[test]
fn native_internal_provider_types_are_classified() {
    let g = SerializedGraph::new();
    for (i, token) in [
        InjectionToken::of::<crate::injector::lazy_module_loader::LazyModuleLoader>(),
        InjectionToken::of::<crate::helpers::external_context_creator::ExternalContextCreator>(),
    ]
    .into_iter()
    .enumerate()
    {
        let result = g.insertNode(node(&format!("internal-{i}"), token));
        assert!(matches!(result.metadata, NodeMetadata::Class(m) if m.internal));
    }
    assert!(g.getNodeById("missing").is_none());
}

#[test]
fn graph_serialization_normalizes_nonfinite_diagnostic_metadata() {
    use crate::{
        adapters::HttpValue as V, inspector::interfaces::entrypoint_interface::Entrypoint,
    };
    let g = SerializedGraph::new();
    g.insertNode(node("a", InjectionToken::named("A")));
    g.insertEntrypoint(
        Entrypoint {
            id: None,
            kind: "http-endpoint".into(),
            methodName: "test".into(),
            className: "A".into(),
            classNodeId: "a".into(),
            key: "test".into(),
            metadata: V::Object(
                [(
                    "metrics".into(),
                    V::Array(vec![
                        V::Number(f64::NAN),
                        V::Number(f64::INFINITY),
                        V::Number(1.),
                    ]),
                )]
                .into(),
            ),
        },
        "a",
    );
    let serialized = g.toString();
    let parsed: serde_json::Value = serde_json::from_str(&serialized).unwrap();
    assert_eq!(parsed["entrypoints"]["a"][0]["metadata"]["metrics"], serde_json::json!([null, null, 1]));
    assert!(parsed.get("metadata").is_none());
    assert!(!serialized.contains("NaN"));
    assert!(
        matches!(g.toJSON().entrypoints["a"][0].metadata.property("metrics"),Some(V::Array(v)) if matches!(v[0],V::Number(n) if n.is_nan()))
    );
}

#[test]
fn edge_identity_uses_serialized_fields_and_preserves_explicit_ids() {
    let left = SerializedGraph::new();
    let right = SerializedGraph::new();
    let a = left.insertEdge(edge());
    assert_eq!(a.id, right.insertEdge(edge()).id);
    let mut custom = edge();
    custom.id = "external-id".into();
    assert_eq!(left.insertEdge(custom).id, "external-id");
    assert_eq!(left.toJSON().edges.len(), 2);
}
