use crate::ServerGrpc;
use futures_util::{Stream, StreamExt};
use prost::Message;
pub use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, ReflectMessage};
use std::{path::Path, pin::Pin, sync::Arc};
use tonic::{
    Request, Response, Status, Streaming,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
};

pub type GrpcMessages<T = DynamicMessage> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;
pub type GrpcCall<T = DynamicMessage> = Request<Streaming<T>>;
pub type GrpcReply<T = DynamicMessage> = Response<GrpcMessages<T>>;

#[derive(Clone)]
pub struct DescriptorCodec(pub MethodDescriptor);
impl Codec for DescriptorCodec {
    type Decode = DynamicMessage;
    type Encode = DynamicMessage;
    type Encoder = Self;
    type Decoder = Self;
    fn encoder(&mut self) -> Self {
        self.clone()
    }
    fn decoder(&mut self) -> Self {
        self.clone()
    }
}
impl Encoder for DescriptorCodec {
    type Item = DynamicMessage;
    type Error = Status;
    fn encode(&mut self, msg: DynamicMessage, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        if msg.descriptor() != self.0.output() {
            return Err(Status::internal("Incorrect protobuf response type"));
        }
        msg.encode(dst)
            .map_err(|_| Status::internal("Cannot encode protobuf response"))
    }
}
impl Decoder for DescriptorCodec {
    type Item = DynamicMessage;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<DynamicMessage>, Status> {
        DynamicMessage::decode(self.0.input(), src)
            .map(Some)
            .map_err(|_| Status::invalid_argument("Invalid protobuf request"))
    }
}
impl ServerGrpc {
    pub fn loadProto(
        files: &[impl AsRef<Path>],
        includes: &[impl AsRef<Path>],
    ) -> Result<DescriptorPool, String> {
        let set = protox::compile(files, includes).map_err(|err| err.to_string())?;
        DescriptorPool::from_file_descriptor_set(set).map_err(|err| err.to_string())
    }
    pub fn createStreamCallMethod<F, Fut>(
        &mut self,
        pool: &DescriptorPool,
        service: &str,
        method: &str,
        handler: F,
    ) -> Result<(), String>
    where
        F: Fn(GrpcCall, MethodDescriptor) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GrpcReply, Status>> + Send + 'static,
    {
        let desc = pool
            .get_service_by_name(service)
            .ok_or_else(|| format!("Unknown gRPC service {service}"))?
            .methods()
            .find(|m| m.name() == method)
            .ok_or_else(|| format!("Unknown gRPC method {method}"))?;
        self.bindGrpcCodec(desc.clone(), DescriptorCodec(desc), handler)
    }
    pub fn bindGrpcCodec<C, F, Fut>(
        &mut self,
        method: MethodDescriptor,
        codec: C,
        handler: F,
    ) -> Result<(), String>
    where
        C: Codec + Clone + Send + Sync + 'static,
        C::Encoder: Send + 'static,
        C::Decoder: Send + 'static,
        C::Decode: Send + 'static,
        C::Encode: Send + 'static,
        F: Fn(GrpcCall<C::Decode>, MethodDescriptor) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GrpcReply<C::Encode>, Status>> + Send + 'static,
    {
        let path = format!("/{}/{}", method.parent_service().full_name(), method.name());
        if !self.dynamic_paths.insert(path.clone()) {
            return Err(format!("Duplicate gRPC route {path}"));
        }
        let handler = Arc::new(handler);
        let router = self.routes.axum_router_mut();
        *router = std::mem::take(router).route(
            &path,
            axum::routing::post(move |req: axum::extract::Request| {
                let handler = handler.clone();
                let method = method.clone();
                let codec = codec.clone();
                async move {
                    let svc = tower::service_fn(move |call: GrpcCall<C::Decode>| {
                        let handler = handler.clone();
                        let method = method.clone();
                        async move {
                            let mut reply = handler(call, method.clone()).await?;
                            if !method.is_server_streaming() {
                                let stream = reply.get_mut();
                                let value = stream.next().await.ok_or_else(|| {
                                    Status::internal(
                                        "The handler completed without emitting a response",
                                    )
                                })??;
                                if stream.next().await.transpose()?.is_some() {
                                    return Err(Status::internal("Multiple unary responses"));
                                }
                                *stream =
                                    Box::pin(futures_util::stream::once(async move { Ok(value) }));
                            }
                            Ok::<_, Status>(reply)
                        }
                    });
                    tonic::server::Grpc::new(codec).streaming(svc, req).await
                }
            }),
        );
        Ok(())
    }
}
