use crate::{
    BaseRpcContext, RequestContextHost, RpcContext, RpcContextCreator, RpcException, Transport,
};
use nest_core::{
    NestApplicationContext,
    injector::instance_wrapper::{InjectionToken, Instance},
};
use serde_json::Value;
use std::{
    any::TypeId,
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Arc, LazyLock, Mutex, RwLock},
};
use tonic::{Request, Response, Status, metadata::MetadataMap, service::Routes};

pub fn getGrpcPackageDefinition<T>(
    file: Option<&std::path::Path>,
    definition: Option<T>,
    loader: impl FnOnce(&std::path::Path) -> Result<T, RpcException>,
) -> Result<T, RpcException> {
    match (file, definition) {
        (Some(_), Some(_)) => Err(crate::InvalidGrpcPackageDefinitionMutexException::new().into()),
        (None, None) => {
            Err(crate::InvalidGrpcPackageDefinitionMissingPackageDefinitionException::new().into())
        }
        (Some(path), None) => loader(path),
        (None, Some(definition)) => Ok(definition),
    }
}
type Binder = fn(&NestApplicationContext, &mut Routes, &mut HashSet<String>) -> Result<(), String>;
static GRPC: LazyLock<RwLock<HashMap<TypeId, Binder>>> = LazyLock::new(Default::default);
pub struct GrpcExplorer;
impl GrpcExplorer {
    pub fn define<T: 'static>(binder: Binder) {
        GRPC.write()
            .unwrap()
            .entry(TypeId::of::<T>())
            .or_insert(binder);
    }
    pub fn bind(app: &NestApplicationContext, routes: &mut Routes) -> Result<(), String> {
        let mut paths = HashSet::new();
        for (key, module) in app.container().getModules().entries() {
            for (token, wrapper) in module.controllers() {
                let InjectionToken::Type(id) = token else {
                    continue;
                };
                if wrapper.class_ref() != Some(id) {
                    continue;
                }
                let bind = GRPC.read().unwrap().get(&id).copied();
                if let Some(register) = bind {
                    register(&app.selectByKey(&key)?, routes, &mut paths)?
                }
            }
        }
        Ok(())
    }
    pub fn path(
        controller: &str,
        key: &str,
        service: Option<&str>,
        method: Option<&str>,
        paths: &mut HashSet<String>,
    ) -> Result<String, String> {
        let meta = crate::createGrpcMethodMetadata(
            controller,
            key,
            service,
            method,
            crate::GrpcMethodStreamingType::NO_STREAMING,
        );
        let service = meta["service"].as_str().unwrap_or_default();
        let rpc = meta["rpc"].as_str().unwrap_or_default();
        if ![service, rpc].iter().all(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_'))
        }) {
            return Err("Invalid gRPC service or method".into());
        }
        let path = format!("/{service}/{rpc}");
        if !paths.insert(path.clone()) {
            return Err(format!("Duplicate gRPC route {path}"));
        }
        Ok(path)
    }
}
fn internal() -> Status {
    Status::internal("Internal server error")
}
async fn invoke<T, I, O, F, Fut>(
    binding: Arc<RpcContextCreator<T>>,
    path: String,
    request: Request<I>,
    f: Arc<F>,
) -> Result<Response<O>, Status>
where
    T: Send + Sync + 'static,
    I: Send + 'static,
    O: Send + 'static,
    F: Fn(Arc<T>, I, MetadataMap) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O, Status>> + Send + 'static,
{
    let peer = request.remote_addr();
    let (metadata, _, input) = request.into_parts();
    let request = Arc::new(Mutex::new(Some(input)));
    let ctx = RpcContext {
        args: BaseRpcContext::new(vec![request.clone(), Arc::new(metadata.clone())]),
        transport: Transport::GRPC,
        pattern: path.clone(),
        peer,
        metadata: grpcPacketMetadata(&metadata),
    };
    let id = binding
        .getContextId(RequestContextHost::create(
            path.into(),
            Value::Null,
            ctx.clone(),
        ))
        .map_err(|_| internal())?;
    let callback = binding
        .create(&id, move |host| {
            Arc::new(move |args| {
                let host = host.clone();
                let f = f.clone();
                let metadata = metadata.clone();
                Box::pin(async move {
                    let input = args
                        .first()
                        .and_then(|v| v.downcast_ref::<Mutex<Option<I>>>())
                        .and_then(|v| v.lock().ok()?.take())
                        .ok_or("Missing protobuf request")?;
                    let result = f(host, input, metadata).await;
                    Ok(Arc::new(Mutex::new(Some(result))) as Instance)
                })
            })
        })
        .await
        .map_err(|_| internal())?;
    let result = callback(vec![request, Arc::new(ctx)])
        .await
        .map_err(|err| match err.status() {
            401 => Status::unauthenticated("Unauthorized"),
            403 => Status::permission_denied("Forbidden"),
            _ => internal(),
        })?;
    let output = result
        .downcast_ref::<Mutex<Option<Result<O, Status>>>>()
        .and_then(|v| v.lock().ok()?.take())
        .ok_or_else(internal)??;
    let mut reply = Response::new(output);
    reply.extensions_mut().insert(id);
    Ok(reply)
}

pub fn grpc_unary<T, I, O, F, Fut>(
    routes: &mut Routes,
    path: String,
    binding: RpcContextCreator<T>,
    handler: F,
) where
    T: Send + Sync + 'static,
    I: prost::Message + Default + 'static,
    O: prost::Message + Default + 'static,
    F: Fn(Arc<T>, I, MetadataMap) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O, Status>> + Send + 'static,
{
    let handler = Arc::new(handler);
    let binding = Arc::new(binding);
    let label = path.clone();
    let router = routes.axum_router_mut();
    *router = std::mem::take(router).route(
        &path,
        axum::routing::post(move |req: axum::extract::Request| {
            let handler = handler.clone();
            let binding = binding.clone();
            let label = label.clone();
            async move {
                let service = tower::service_fn(move |request| {
                    invoke(binding.clone(), label.clone(), request, handler.clone())
                });
                tonic::server::Grpc::new(tonic_prost::ProstCodec::<O, I>::default())
                    .unary(service, req)
                    .await
            }
        }),
    );
}

// The DI scope is leased until the body ends or HTTP/2 cancels the call.
async fn invoke_stream<T, I, O, F, Fut, S>(
    binding: Arc<RpcContextCreator<T>>,
    path: String,
    request: Request<I>,
    handler: Arc<F>,
) -> Result<Response<impl tokio_stream::Stream<Item = Result<O, Status>> + Send + 'static>, Status>
where
    T: Send + Sync + 'static,
    I: Send + 'static,
    O: Send + 'static,
    F: Fn(Arc<T>, I, MetadataMap) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<S, Status>> + Send + 'static,
    S: tokio_stream::Stream<Item = Result<O, Status>> + Send + 'static,
{
    let response = invoke(binding, path, request, handler).await?;
    let (metadata, stream, extensions) = response.into_parts();
    let leased = futures_util::stream::unfold(
        (Box::pin(stream), extensions),
        |(mut stream, lease)| async move {
            use futures_util::StreamExt;
            let item = stream.next().await?;
            Some((item, (stream, lease)))
        },
    );
    let mut response = Response::new(leased);
    *response.metadata_mut() = metadata;
    Ok(response)
}
pub fn grpc_server_streaming<T, I, O, F, Fut, S>(
    routes: &mut Routes,
    path: String,
    binding: RpcContextCreator<T>,
    handler: F,
) where
    T: Send + Sync + 'static,
    I: prost::Message + Default + 'static,
    O: prost::Message + Default + 'static,
    S: tokio_stream::Stream<Item = Result<O, Status>> + Send + 'static,
    F: Fn(Arc<T>, I, MetadataMap) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<S, Status>> + Send + 'static,
{
    let handler = Arc::new(handler);
    let binding = Arc::new(binding);
    let label = path.clone();
    let router = routes.axum_router_mut();
    *router = std::mem::take(router).route(
        &path,
        axum::routing::post(move |req: axum::extract::Request| {
            let handler = handler.clone();
            let binding = binding.clone();
            let label = label.clone();
            async move {
                let service = tower::service_fn(move |request| {
                    invoke_stream(binding.clone(), label.clone(), request, handler.clone())
                });
                tonic::server::Grpc::new(tonic_prost::ProstCodec::<O, I>::default())
                    .server_streaming(service, req)
                    .await
            }
        }),
    );
}

pub fn grpc_client_streaming<T, I, O, F, Fut>(
    routes: &mut Routes,
    path: String,
    binding: RpcContextCreator<T>,
    handler: F,
) where
    T: Send + Sync + 'static,
    I: prost::Message + Default + 'static,
    O: prost::Message + Default + 'static,
    F: Fn(Arc<T>, tonic::Streaming<I>, MetadataMap) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O, Status>> + Send + 'static,
{
    let handler = Arc::new(handler);
    let binding = Arc::new(binding);
    let label = path.clone();
    let router = routes.axum_router_mut();
    *router = std::mem::take(router).route(
        &path,
        axum::routing::post(move |req: axum::extract::Request| {
            let handler = handler.clone();
            let binding = binding.clone();
            let label = label.clone();
            async move {
                let service = tower::service_fn(move |request| {
                    invoke(binding.clone(), label.clone(), request, handler.clone())
                });
                tonic::server::Grpc::new(tonic_prost::ProstCodec::<O, I>::default())
                    .client_streaming(service, req)
                    .await
            }
        }),
    );
}

pub fn grpc_streaming<T, I, O, F, Fut, S>(
    routes: &mut Routes,
    path: String,
    binding: RpcContextCreator<T>,
    handler: F,
) where
    T: Send + Sync + 'static,
    I: prost::Message + Default + 'static,
    O: prost::Message + Default + 'static,
    S: tokio_stream::Stream<Item = Result<O, Status>> + Send + 'static,
    F: Fn(Arc<T>, tonic::Streaming<I>, MetadataMap) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<S, Status>> + Send + 'static,
{
    let handler = Arc::new(handler);
    let binding = Arc::new(binding);
    let label = path.clone();
    let router = routes.axum_router_mut();
    *router = std::mem::take(router).route(
        &path,
        axum::routing::post(move |req: axum::extract::Request| {
            let handler = handler.clone();
            let binding = binding.clone();
            let label = label.clone();
            async move {
                let service = tower::service_fn(move |request| {
                    invoke_stream(binding.clone(), label.clone(), request, handler.clone())
                });
                tonic::server::Grpc::new(tonic_prost::ProstCodec::<O, I>::default())
                    .streaming(service, req)
                    .await
            }
        }),
    );
}

/// Single-valued text headers only. Keep repeated and binary data on the call.
pub fn grpcPacketMetadata(metadata: &MetadataMap) -> crate::PacketMetadata {
    use tonic::metadata::KeyRef;
    metadata
        .keys()
        .filter_map(|key| {
            let KeyRef::Ascii(key) = key else { return None };
            let mut values = metadata.get_all(key).iter();
            let first = values.next()?.to_str().ok()?;
            values
                .next()
                .is_none()
                .then(|| (key.to_string(), first.to_owned()))
        })
        .collect()
}

pub const DEFAULT_MAX_PENDING_RESPONSES: usize = 1000;
/// A push producer cannot wait on HTTP/2 flow control. Preserve a synchronous
/// batch that starts with an empty queue, then bound subsequent live values.
/// Pull-based Rust streams are polled by tonic and need no extra queue.
pub struct GrpcEmitter<T> {
    queue: Arc<Mutex<Queue<T>>>,
    ready: Arc<tokio::sync::Notify>,
    limit: usize,
}
struct Queue<T> {
    pending: std::collections::VecDeque<T>,
    batch: usize,
    error: Option<Status>,
    closed: bool,
}
struct Drain<T>(Arc<Mutex<Queue<T>>>);
impl<T> Drop for Drain<T> {
    fn drop(&mut self) {
        let mut q = self.0.lock().unwrap();
        q.closed = true;
        let values = std::mem::take(&mut q.pending);
        drop(q);
        drop(values);
    }
}
impl<T> Drop for GrpcEmitter<T> {
    fn drop(&mut self) {
        self.queue.lock().unwrap().closed = true;
        self.ready.notify_one();
    }
}
impl<T: Send + 'static> GrpcEmitter<T> {
    pub fn channel(
        limit: Option<usize>,
    ) -> (
        Self,
        impl futures_util::Stream<Item = Result<T, Status>> + Send + 'static,
    ) {
        let queue = Arc::new(Mutex::new(Queue {
            pending: Default::default(),
            batch: 0,
            error: None,
            closed: false,
        }));
        let ready = Arc::new(tokio::sync::Notify::new());
        let emitter = Self {
            queue: queue.clone(),
            ready: ready.clone(),
            limit: limit.unwrap_or(DEFAULT_MAX_PENDING_RESPONSES),
        };
        let stream =
            futures_util::stream::unfold((Drain(queue), ready), |(drain, ready)| async move {
                loop {
                    let next = {
                        let mut q = drain.0.lock().unwrap();
                        if let Some(value) = q.pending.pop_front() {
                            q.batch = q.batch.saturating_sub(1);
                            Some(Ok(value))
                        } else if let Some(err) = q.error.take() {
                            Some(Err(err))
                        } else if q.closed {
                            return None;
                        } else {
                            None
                        }
                    };
                    if let Some(next) = next {
                        return Some((next, (drain, ready)));
                    }
                    ready.notified().await;
                }
            });
        (emitter, stream)
    }
    pub fn emit(&self, value: T) -> Result<(), Status> {
        self.emitBatch(vec![value])
    }
    pub fn emitBatch(&self, values: Vec<T>) -> Result<(), Status> {
        let mut q = self.queue.lock().unwrap();
        if q.closed {
            return Err(Status::cancelled("gRPC call ended"));
        }
        if q.pending.is_empty() {
            q.batch = values.len()
        } else if self.limit != 0
            && q.pending
                .len()
                .saturating_sub(q.batch)
                .saturating_add(values.len())
                > self.limit
        {
            let err = Status::resource_exhausted(
                "Too many responses are waiting for the client to read them",
            );
            q.error = Some(err.clone());
            q.closed = true;
            let discarded = std::mem::take(&mut q.pending);
            drop(q);
            self.ready.notify_one();
            drop(discarded);
            return Err(err);
        }
        q.pending.extend(values);
        drop(q);
        self.ready.notify_one();
        Ok(())
    }
}
