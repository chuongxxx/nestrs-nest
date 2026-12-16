use nest_core::{Module, interfaces::module_definition_interface::NativeModule};
use nest_platform_socket_io::{IoAdapter, IoAdapterOptions};
use nest_testing::{Test, TestingModuleOptions};
use nest_websockets::{Gateway, GatewayReply, WebSocketsController, WsException};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::time::{sleep, timeout};

#[derive(Default)]
#[Module]
struct Root;

struct FixturePrincipal {
    room: &'static str,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Requires Node and official socket.io-client@4.8.1 on NODE_PATH"]
async fn verifies_namespace_handshake_and_isolates_server_selected_rooms() {
    let connects = Arc::new(AtomicUsize::new(0));
    let disconnects = Arc::new(AtomicUsize::new(0));
    let controller = Arc::new(WebSocketsController::default());
    controller
        .registerGateway(
            Gateway::new("/secured")
                .onConnection({
                    let connects = connects.clone();
                    move |client| {
                        let connects = connects.clone();
                        async move {
                            assert!(client.verifiedPrincipal::<FixturePrincipal>().is_some());
                            connects.fetch_add(1, SeqCst);
                            Ok(())
                        }
                    }
                })
                .onDisconnect({
                    let disconnects = disconnects.clone();
                    move |client| {
                        let disconnects = disconnects.clone();
                        async move {
                            assert!(client.verifiedPrincipal::<FixturePrincipal>().is_some());
                            disconnects.fetch_add(1, SeqCst);
                            Ok(())
                        }
                    }
                })
                .subscribeMessage("subscribe", |_, context| async move {
                    let principal = context
                        .client
                        .verifiedPrincipal::<FixturePrincipal>()
                        .ok_or_else(|| WsException::new("no verified principal"))?;
                    context.client.joinRoom(principal.room).await?;
                    Ok(GatewayReply::Value(
                        json!({"status":"ok", "room":principal.room}),
                    ))
                })
                .subscribeMessage("publish", |_, context| async move {
                    let principal = context
                        .client
                        .verifiedPrincipal::<FixturePrincipal>()
                        .ok_or_else(|| WsException::new("no verified principal"))?;
                    context
                        .client
                        .emitToRoom(
                            principal.room,
                            "notice",
                            json!({"data":"for-verified-room"}),
                        )
                        .await?;
                    Ok(GatewayReply::Value(json!({"status":"ok"})))
                }),
        )
        .unwrap();
    controller
        .registerGateway(
            Gateway::new("/open").subscribeMessage("probe", |_, context| async move {
                assert!(
                    context
                        .client
                        .verifiedPrincipal::<FixturePrincipal>()
                        .is_none()
                );
                Ok(GatewayReply::Value(json!({"open": true})))
            }),
        )
        .unwrap();
    let app = Test::createTestingModule(Root::definition())
        .compile(TestingModuleOptions::default())
        .await
        .unwrap()
        .createNestApplication();
    app.useWebSocketAdapter(Arc::new(
        IoAdapter::new(controller, IoAdapterOptions::default()).withNamespaceAuth(
            "/secured",
            |authorization| async move {
                let room = match authorization.as_str() {
                    "Bearer fixture-a" => "group-a",
                    "Bearer fixture-b" => "group-b",
                    _ => return None,
                };
                Some(FixturePrincipal { room })
            },
        ),
    ))
    .unwrap();
    let address = app.listenWithHost(0, "127.0.0.1").await.unwrap();
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/namespace-auth-room.cjs"
    );
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("node")
            .args([fixture, &format!("http://{address}")])
            .output()
    })
    .await
    .unwrap()
    .unwrap();
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    print!("{}", String::from_utf8_lossy(&output.stdout));
    assert!(output.status.success());
    timeout(Duration::from_secs(3), async {
        while disconnects.load(SeqCst) < 2 {
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        connects.load(SeqCst),
        2,
        "rejected connections must not invoke handlers"
    );
    assert_eq!(disconnects.load(SeqCst), 2);
    app.close().await.unwrap();
}
