use nest_microservices::{
    ClientOptions, ClientProxyFactory, RpcResult, Server, ServerTCP, TcpOptions,
};
use serde_json::json;
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn emit_can_reach_a_message_handler_without_an_rpc_id() {
    let registry = Arc::new(Server::default());
    let (send, mut recv) = mpsc::channel(1);
    registry.addHandler("record", false, move |value, _| {
        let send = send.clone();
        async move {
            send.send(value).await.unwrap();
            Ok(RpcResult::Empty)
        }
    });
    let (tx, mut rx) = mpsc::channel(1);
    registry.addHandler(json!({"z":1,"a":["x",2]}), true, move |data, _| {
        let tx = tx.clone();
        async move {
            tx.send(data).await.unwrap();
            Ok(RpcResult::Empty)
        }
    });
    let options = TcpOptions {
        address: (Ipv4Addr::LOCALHOST, 0).into(),
        ..TcpOptions::default()
    };
    let server = ServerTCP::withServer(options, registry);
    let address = server.listen().await.unwrap();
    let client = ClientProxyFactory::create(ClientOptions::Tcp {
        address,
        options: Default::default(),
    })
    .unwrap();
    client
        .emit(
            json!("record"),
            json!({"field": "value"}),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), recv.recv()).await.unwrap(),
        Some(json!({"field": "value"}))
    );
    client
        .emit(json!({"a":["x",2],"z":1.0}), json!(42), Default::default())
        .await
        .unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), rx.recv()).await.unwrap(),
        Some(json!(42))
    );
    client.close().await.unwrap();
    server.close().await.unwrap();
}
