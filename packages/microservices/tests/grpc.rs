#![cfg(feature = "grpc")]

use nest_microservices::{ClientGrpc, GrpcOptions, ServerGrpc};
use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::time::timeout;
use tonic::{service::Routes, transport::Endpoint};
use tonic_health::{
    ServingStatus,
    pb::{HealthCheckRequest, health_client::HealthClient},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serves_a_protobuf_service_over_http2() {
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("fixture", ServingStatus::Serving)
        .await;
    let mut routes = Routes::builder();
    routes.add_service(health);
    let server = ServerGrpc::new(
        routes.routes(),
        GrpcOptions {
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            ..GrpcOptions::default()
        },
    );
    let address = server.listen().await.unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    let client = ClientGrpc::new(endpoint);
    timeout(Duration::from_secs(5), async {
        let mut health = client.getService(HealthClient::new).await.unwrap();
        let status = health
            .check(HealthCheckRequest {
                service: "fixture".into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(status.status, 1);
        client.close().await;
        server.close().await.unwrap();
    })
    .await
    .unwrap();
}

use nest_core::{
    Module, NestFactory, NestFactoryOptions, interfaces::module_definition_interface::NativeModule,
};
use nest_microservices::GrpcService;
use tokio_stream::StreamExt;
use tonic_health::pb::HealthCheckResponse;
type ReplyStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<HealthCheckResponse, tonic::Status>> + Send>,
>;
static DROPS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
#[derive(Default)]
struct Service;
impl Drop for Service {
    fn drop(&mut self) {
        DROPS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
#[GrpcService(scope=REQUEST)]
impl Service {
    #[GrpcServerStreamMethod("grpc.health.v1.Health", "Watch")]
    async fn watch(
        &self,
        #[Payload] input: HealthCheckRequest,
    ) -> Result<ReplyStream, tonic::Status> {
        if input.service == "overload" {
            let (emitter, stream) = nest_microservices::GrpcEmitter::channel(Some(1));
            emitter.emitBatch(vec![
                HealthCheckResponse { status: 1 },
                HealthCheckResponse { status: 2 },
            ])?;
            emitter.emit(HealthCheckResponse { status: 3 })?;
            assert_eq!(
                emitter
                    .emit(HealthCheckResponse { status: 4 })
                    .unwrap_err()
                    .code(),
                tonic::Code::ResourceExhausted
            );
            return Ok(Box::pin(stream));
        }
        if input.service == "cancel" {
            return Ok(Box::pin(
                tokio_stream::once(Ok(HealthCheckResponse { status: 1 }))
                    .chain(futures_util::stream::pending()),
            ));
        }
        Ok(Box::pin(tokio_stream::iter([
            Ok(HealthCheckResponse { status: 1 }),
            Ok(HealthCheckResponse { status: 2 }),
            Err({
                let mut status = tonic::Status::aborted("end");
                status
                    .metadata_mut()
                    .insert("x-finish", "terminal".parse().unwrap());
                status
            }),
        ])))
    }
    #[GrpcClientStreamMethod("test.Echo", "Count")]
    async fn count(
        &self,
        #[Payload] mut requests: tonic::Streaming<HealthCheckRequest>,
    ) -> Result<HealthCheckResponse, tonic::Status> {
        let mut status = 0;
        while requests.message().await?.is_some() {
            status += 1;
        }
        Ok(HealthCheckResponse { status })
    }
    #[GrpcStreamMethod("test.Echo", "Echo")]
    async fn echo(
        &self,
        #[Payload] data: tonic::Streaming<HealthCheckRequest>,
    ) -> Result<ReplyStream, tonic::Status> {
        Ok(Box::pin(data.map(|request| {
            request.map(|input| HealthCheckResponse {
                status: input.service.len() as i32,
            })
        })))
    }
    #[GrpcStreamCall("test.Echo", "Direct")]
    async fn direct(
        &self,
        #[Payload] data: tonic::Streaming<HealthCheckRequest>,
    ) -> Result<ReplyStream, tonic::Status> {
        self.echo(data).await
    }

    #[GrpcMethod("grpc.health.v1.Health", "Check")]
    async fn check(
        &self,
        #[Payload] input: HealthCheckRequest,
        #[Ctx] metadata: tonic::metadata::MetadataMap,
    ) -> Result<HealthCheckResponse, tonic::Status> {
        if input.service != "auto" || metadata.get("x-check").is_none() {
            return Err(tonic::Status::not_found("missing"));
        }
        Ok(HealthCheckResponse { status: 1 })
    }
}
#[derive(Default)]
#[Module(controllers=[Service])]
struct GrpcRoot;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_discovers_request_scoped_controller_without_manual_routes() {
    let app = NestFactory::createApplicationContext(
        &GrpcRoot::definition(),
        NestFactoryOptions::embedded(),
    )
    .await
    .unwrap();
    let server = ServerGrpc::new(
        Routes::default(),
        GrpcOptions {
            address: "127.0.0.1:0".parse().unwrap(),
            ..Default::default()
        },
    );
    let address = server.listenWithContext(&app).await.unwrap();
    let client = ClientGrpc::new(Endpoint::from_shared(format!("http://{address}")).unwrap());
    let mut health = client.getService(HealthClient::new).await.unwrap();
    let mut req = tonic::Request::new(HealthCheckRequest {
        service: "auto".into(),
    });
    req.metadata_mut().insert("x-check", "yes".parse().unwrap());
    assert_eq!(health.check(req).await.unwrap().into_inner().status, 1);
    assert_eq!(
        health
            .check(HealthCheckRequest {
                service: "auto".into()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    client.close().await;
    server.close().await.unwrap();
    app.close(None).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn grpc_streams_preserve_order_backpressure_status_and_cancellation() {
    use axum::http::uri::PathAndQuery;
    use tonic::{Request, client::Grpc};
    let app = NestFactory::createApplicationContext(
        &GrpcRoot::definition(),
        NestFactoryOptions::embedded(),
    )
    .await
    .unwrap();
    let server = ServerGrpc::new(
        Routes::default(),
        GrpcOptions {
            address: "127.0.0.1:0".parse().unwrap(),
            ..Default::default()
        },
    );
    let address = server.listenWithContext(&app).await.unwrap();
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = HealthClient::new(channel.clone());
    let mut grpc = Grpc::new(channel);
    type Codec = tonic_prost::ProstCodec<HealthCheckRequest, HealthCheckResponse>;
    timeout(Duration::from_secs(10), async {
        let mut replies = health
            .watch(HealthCheckRequest {
                service: "ordered".into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(replies.message().await.unwrap().unwrap().status, 1);
        assert_eq!(replies.message().await.unwrap().unwrap().status, 2);

        let terminal = replies.message().await.unwrap_err();
        assert_eq!(terminal.code(), tonic::Code::Aborted);
        assert_eq!(terminal.metadata().get("x-finish").unwrap(), "terminal");
        let overload = health
            .watch(HealthCheckRequest {
                service: "overload".into(),
            })
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(overload.code(), tonic::Code::ResourceExhausted);
        let requests = || {
            Request::new(tokio_stream::iter((1..=128).map(|n| HealthCheckRequest {
                service: "x".repeat(n),
            })))
        };
        grpc.ready().await.unwrap();
        assert_eq!(
            grpc.client_streaming(
                requests(),
                PathAndQuery::from_static("/test.Echo/Count"),
                Codec::default()
            )
            .await
            .unwrap()
            .into_inner()
            .status,
            128
        );
        for path in ["/test.Echo/Echo", "/test.Echo/Direct"] {
            grpc.ready().await.unwrap();
            let mut stream = grpc
                .streaming(
                    requests(),
                    PathAndQuery::from_static(path),
                    Codec::default(),
                )
                .await
                .unwrap()
                .into_inner();
            for i in 1..=128 {
                if i % 16 == 0 {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                assert_eq!(stream.message().await.unwrap().unwrap().status, i);
            }
            assert!(stream.message().await.unwrap().is_none());
        }
        let mut response = health
            .watch(HealthCheckRequest {
                service: "cancel".into(),
            })
            .await
            .unwrap()
            .into_inner();
        response.message().await.unwrap().unwrap();
        let before = DROPS.load(std::sync::atomic::Ordering::SeqCst);
        drop(response);
        while DROPS.load(std::sync::atomic::Ordering::SeqCst) <= before {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    server.close().await.unwrap();
    app.close(None).await.unwrap();
}

#[tokio::test]
async fn runtime_proto_routes_receive_raw_call_metadata_and_streams() {
    use axum::http::uri::PathAndQuery;
    use nest_microservices::{DynamicMessage, GrpcCall, GrpcMessages, GrpcReply, MethodDescriptor};
    use tonic::{Request, Response, Status, client::Grpc};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let pool = ServerGrpc::loadProto(&[root.join("dynamic.proto")], &[root]).unwrap();
    let mut server = ServerGrpc::new(
        Routes::default(),
        GrpcOptions {
            address: "127.0.0.1:0".parse().unwrap(),
            ..Default::default()
        },
    );
    async fn handler(call: GrpcCall, desc: MethodDescriptor) -> Result<GrpcReply, Status> {
        if call.metadata().get("x-probe").is_none() {
            return Err(Status::unauthenticated("missing header"));
        }
        let stream = call.into_inner().map(move |request| {
            let req = request?;
            let value = req.get_field_by_name("service").unwrap();
            let mut msg = DynamicMessage::new(desc.output());
            msg.set_field_by_name(
                "status",
                prost_reflect::Value::I32(value.as_str().unwrap().len() as i32),
            );
            Ok(msg)
        });
        let mut reply = Response::new(Box::pin(stream) as GrpcMessages);
        reply
            .metadata_mut()
            .insert("x-result", "runtime".parse().unwrap());
        Ok(reply)
    }
    for method in ["Inspect", "Duplex"] {
        server
            .createStreamCallMethod(&pool, "nested.runtime.Probe", method, handler)
            .unwrap();
    }
    assert!(
        server
            .createStreamCallMethod(&pool, "nested.runtime.Probe", "Inspect", handler)
            .is_err()
    );
    let addr = server.listen().await.unwrap();
    let mut client = Grpc::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );
    type Codec = tonic_prost::ProstCodec<HealthCheckRequest, HealthCheckResponse>;
    client.ready().await.unwrap();
    let mut req = Request::new(HealthCheckRequest {
        service: "hello".into(),
    });
    req.metadata_mut().insert("x-probe", "ok".parse().unwrap());
    let result = client
        .unary(
            req,
            PathAndQuery::from_static("/nested.runtime.Probe/Inspect"),
            Codec::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.metadata().get("x-result").unwrap(), "runtime");
    assert_eq!(result.into_inner().status, 5);
    client.ready().await.unwrap();
    let mut req = Request::new(tokio_stream::iter((1..=32).map(|i| HealthCheckRequest {
        service: "a".repeat(i),
    })));
    req.metadata_mut().insert("x-probe", "ok".parse().unwrap());
    let mut stream = client
        .streaming(
            req,
            PathAndQuery::from_static("/nested.runtime.Probe/Duplex"),
            Codec::default(),
        )
        .await
        .unwrap()
        .into_inner();
    for i in 1..=32 {
        assert_eq!(stream.message().await.unwrap().unwrap().status, i);
    }
    assert!(stream.message().await.unwrap().is_none());
    server.close().await.unwrap();
}

#[tokio::test]
async fn grpc_push_batches_cancel_and_filter_packet_metadata() {
    use nest_microservices::{GrpcEmitter, grpcPacketMetadata};
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("id", "single".parse().unwrap());
    metadata.append("repeat", "first".parse().unwrap());
    metadata.append("repeat", "second".parse().unwrap());
    metadata.insert_bin(
        "blob-bin",
        tonic::metadata::MetadataValue::from_bytes(b"bin"),
    );
    let result = grpcPacketMetadata(&metadata);
    assert_eq!(result.len(), 1);
    assert_eq!(result["id"], "single");
    let (tx, rx) = GrpcEmitter::channel(Some(1));
    let mut rx = Box::pin(rx);
    tx.emitBatch(vec![1, 2, 3]).unwrap();
    tx.emit(4).unwrap();
    for n in 1..=4 {
        assert_eq!(rx.next().await.unwrap().unwrap(), n);
    }
    drop(rx);
    assert_eq!(tx.emit(5).unwrap_err().code(), tonic::Code::Cancelled);
    let (tx, rx) = GrpcEmitter::channel(Some(0));
    for n in 0..1100 {
        tx.emit(n).unwrap();
    }
    drop(tx);
    assert_eq!(futures_util::StreamExt::count(rx).await, 1100);
}

#[tokio::test]
async fn external_tonic_prost_codec_handles_native_message_types() {
    use nest_microservices::{GrpcCall, GrpcMessages};
    use tonic::{Request, Response, client::Grpc};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let pool = ServerGrpc::loadProto(&[root.join("dynamic.proto")], &[root]).unwrap();
    let desc = pool
        .get_service_by_name("nested.runtime.Probe")
        .unwrap()
        .methods()
        .find(|m| m.name() == "Inspect")
        .unwrap();
    let mut server = ServerGrpc::new(
        Routes::default(),
        GrpcOptions {
            address: "127.0.0.1:0".parse().unwrap(),
            ..Default::default()
        },
    );
    server
        .bindGrpcCodec(
            desc,
            tonic_prost::ProstCodec::<HealthCheckResponse, HealthCheckRequest>::default(),
            |mut call: GrpcCall<HealthCheckRequest>, _| async move {
                let row = call.get_mut().message().await?.unwrap();
                let result = HealthCheckResponse {
                    status: row.service.len() as i32,
                };
                Ok(Response::new(
                    Box::pin(tokio_stream::once(Ok(result))) as GrpcMessages<HealthCheckResponse>
                ))
            },
        )
        .unwrap();
    let addr = server.listen().await.unwrap();
    let mut client = Grpc::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );
    client.ready().await.unwrap();
    let result = client
        .unary(
            Request::new(HealthCheckRequest {
                service: "codec".into(),
            }),
            axum::http::uri::PathAndQuery::from_static("/nested.runtime.Probe/Inspect"),
            tonic_prost::ProstCodec::<HealthCheckRequest, HealthCheckResponse>::default(),
        )
        .await
        .unwrap();
    assert_eq!(result.into_inner().status, 5);
    server.close().await.unwrap();
}
