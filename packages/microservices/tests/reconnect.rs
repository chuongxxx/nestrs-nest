#![cfg(all(feature = "rmq", feature = "redis", feature = "nats"))]
use nest_microservices::{
    ClientNats, ClientProxy, ClientRMQ, ClientRedis, NatsOptions, RedisOptions, RmqOptions,
};
use serde_json::json;
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    time::{Duration, sleep, timeout},
};
async fn recover(remote: String, build: impl FnOnce(u16) -> Box<dyn ClientProxy>) {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build(proxy.local_addr().unwrap().port());
    let (cut, wait) = tokio::sync::oneshot::channel();
    let (restored, mut ready) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(async move {
        let (mut incoming, _) = proxy.accept().await.unwrap();
        let mut upstream = TcpStream::connect(&remote).await.unwrap();
        tokio::select! {_=wait=>{},_=copy_bidirectional(&mut incoming,&mut upstream)=>{}}
        drop(incoming);
        drop(upstream);
        let (mut next, _) = proxy.accept().await.unwrap();
        let mut upstream = TcpStream::connect(remote).await.unwrap();
        restored.send_replace(true);
        let _ = copy_bidirectional(&mut next, &mut upstream).await;
    });
    client.connect().await.unwrap();
    let _ = cut.send(());
    sleep(Duration::from_millis(250)).await;
    timeout(Duration::from_secs(12), async {
        loop {
            if client
                .emit(json!("probe"), json!(1), Default::default())
                .await
                .is_ok()
                && client.connect().await.is_ok()
                && *ready.borrow_and_update()
            {
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap();
    let _ = client.close().await;
    drop(client);
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}
#[tokio::test]
#[ignore = "requires Docker Redis, RabbitMQ and NATS"]
async fn clients_recover_after_a_dropped_broker_connection() {
    let remote = |name: &str| {
        std::env::var(name)
            .unwrap()
            .split("://")
            .last()
            .unwrap()
            .trim_end_matches('/')
            .to_owned()
    };
    recover(remote("NEST_TEST_REDIS_URL"), |port| {
        Box::new(
            ClientRedis::new(RedisOptions {
                url: format!("redis://127.0.0.1:{port}/"),
                ..Default::default()
            })
            .unwrap(),
        )
    })
    .await;
    recover(
        format!("127.0.0.1:{}", remote("NEST_TEST_RMQ_PORT")),
        |port| {
            Box::new(
                ClientRMQ::new(RmqOptions {
                    port,
                    queue: format!("reconnect-{}", uuid::Uuid::new_v4()),
                    ..Default::default()
                })
                .unwrap(),
            )
        },
    )
    .await;
    recover(remote("NEST_TEST_NATS_URL"), |port| {
        Box::new(
            ClientNats::new(NatsOptions {
                servers: vec![format!("nats://127.0.0.1:{port}").parse().unwrap()],
                ..Default::default()
            })
            .unwrap(),
        )
    })
    .await;
}
