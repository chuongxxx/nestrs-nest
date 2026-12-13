use crate::injector::container::NestContainer;
use crate::inspector::{
    GraphInspector,
    interfaces::serialized_graph_metadata_interface::{GraphCause, SerializedGraphMetadata},
    partial_graph_host::PartialGraphHost,
    serialized_graph::SerializedGraphStatus,
};
use std::sync::Arc;
#[test]
fn partial_graph_contains_cause_and_snapshot() {
    let graph = crate::inspector::SerializedGraph::new();
    let metadata = SerializedGraphMetadata { cause: GraphCause::Unknown { error: "incomplete".into() }};
    graph.set_status(SerializedGraphStatus::Partial);
    graph.set_metadata(metadata.clone());
    assert_eq!(graph.toJSON().status, SerializedGraphStatus::Partial);
    assert_eq!(graph.toJSON().metadata, Some(metadata));
    let c = Arc::new(NestContainer::default());
    let i = GraphInspector::new(c.clone());
    let cause = GraphCause::Unknown {
        error: "missing provider".into(),
    };
    i.registerPartial(cause.clone());
    let expected = Some(SerializedGraphMetadata { cause });
    let graph = c.serializedGraph();
    assert_eq!(graph.toJSON().status, SerializedGraphStatus::Partial);
    assert_eq!(graph.toJSON().metadata, expected);
    assert_eq!(PartialGraphHost::toJSON(), Some(graph.toJSON()));
    assert!(
        PartialGraphHost::toString()
            .unwrap()
            .contains("missing provider")
    );
}
