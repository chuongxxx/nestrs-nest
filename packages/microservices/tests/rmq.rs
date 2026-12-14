#![cfg(feature = "rmq")]

use nest_microservices::{
    ClientProxy, ClientRMQ, RmqOptions, RpcResult, Server, ServerRMQ, Transport,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a local AMQP broker at NEST_TEST_RMQ_PORT"]
async fn rabbitmq_correlates_replies_and_dispatches_events() {
    let options = RmqOptions {
        port: std::env::var("NEST_TEST_RMQ_PORT")
            .unwrap()
            .parse()
            .unwrap(),
        queue: format!("nest-test-{}", Uuid::new_v4().simple()),
        ..RmqOptions::default()
    };
    let server = Arc::new(Server::default());
    server.addHandler("sum", false, |value, context| async move {
        assert_eq!(context.transport, Transport::RMQ);
        assert!(context.rmq().unwrap().getMessage().content.is_some());
        Ok(RpcResult::Value(value))
    });
    let (events, mut received) = mpsc::channel(1);
    server.addHandler("updated", true, move |value, context| {
        let events = events.clone();
        async move {
            events.send((value, context.metadata)).await.unwrap();
            Ok(RpcResult::Empty)
        }
    });
    let transport = ServerRMQ::new(server, options.clone());
    transport.listen().await.unwrap();
    let client = ClientRMQ::new(options).unwrap();
    let (first, second) = tokio::join!(
        client.send(json!("sum"), json!("chào")),
        client.send(json!("sum"), json!(null))
    );
    assert_eq!(first.unwrap(), json!("chào"));
    assert_eq!(second.unwrap(), json!(null));
    client
        .emitRecord(
            json!("updated"),
            nest_microservices::RmqRecordBuilder::new(json!(17))
                .setOptions(nest_microservices::RmqRecordOptions {
                    headers: [("trace".into(), "abc".into())].into(),
                    priority: Some(1),
                    ..Default::default()
                })
                .build(),
        )
        .await
        .unwrap();
    let (event, metadata) = timeout(Duration::from_secs(3), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event, json!(17));
    assert_eq!(metadata.get("trace").unwrap(), "abc");
    client.close().await.unwrap();
    transport.close().await.unwrap();
}
