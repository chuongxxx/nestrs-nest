use crate::GrpcOptions;
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    net::TcpListener,
    sync::{Mutex, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    service::Routes,
    transport::{Server, ServerTlsConfig},
};

struct Runtime {
    address: SocketAddr,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

#[derive(Clone)]
pub struct ServerGrpc {
    pub(crate) routes: Routes,
    pub(crate) dynamic_paths: std::collections::HashSet<String>,
    options: GrpcOptions,
    tls: Option<ServerTlsConfig>,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerGrpc {
    pub fn new(routes: Routes, options: GrpcOptions) -> Self {
        Self {
            routes,
            dynamic_paths: Default::default(),
            options,
            tls: None,
            runtime: Arc::default(),
        }
    }
    pub fn withTls(mut self, tls: ServerTlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }
    pub async fn listenWithContext(
        &self,
        app: &NestApplicationContext,
    ) -> Result<SocketAddr, String> {
        let mut server = self.clone();
        crate::GrpcExplorer::bind(app, &mut server.routes)?;
        server.listen().await
    }
    pub async fn listen(&self) -> Result<SocketAddr, String> {
        if self.options.maxConcurrentStreams == 0
            || self.options.shutdownTimeout.is_zero()
            || self
                .options
                .requestTimeout
                .is_some_and(|duration| duration.is_zero())
        {
            return Err("invalid gRPC server limits".into());
        }
        let mut runtime = self.runtime.lock().await;
        if let Some(active) = runtime.as_ref().filter(|active| !active.task.is_finished()) {
            return Ok(active.address);
        }
        let mut builder =
            Server::builder().max_concurrent_streams(self.options.maxConcurrentStreams);
        if let Some(timeout) = self.options.requestTimeout {
            builder = builder.timeout(timeout);
        }
        if let Some(tls) = &self.tls {
            builder = builder
                .tls_config(tls.clone())
                .map_err(|error| error.to_string())?;
        }
        let listener = TcpListener::bind(self.options.address)
            .await
            .map_err(|error| error.to_string())?;
        let address = listener.local_addr().map_err(|error| error.to_string())?;
        let routes = builder.add_routes(self.routes.clone());
        let (stop, mut shutdown) = watch::channel(false);
        let task = tokio::spawn(async move {
            routes
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = shutdown.wait_for(|closed| *closed).await;
                })
                .await
        });
        *runtime = Some(Runtime {
            address,
            stop,
            task,
        });
        Ok(address)
    }
    pub async fn close(&self) -> Result<(), String> {
        let mut runtime = self.runtime.lock().await;
        let Some(active) = runtime.as_mut() else {
            return Ok(());
        };
        active.stop.send_replace(true);
        let result = match timeout(self.options.shutdownTimeout, &mut active.task).await {
            Ok(Ok(outcome)) => outcome.map_err(|error| error.to_string()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(_) => {
                active.task.abort();
                let _ = (&mut active.task).await;
                Err("gRPC shutdown exceeded its deadline".into())
            }
        };
        runtime.take();
        result
    }
}
impl NativeTransport for ServerGrpc {
    fn start(&self, app: NestApplicationContext) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.listenWithContext(&app).await.map(|_| ()) })
    }
    fn stop(&self) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.close().await })
    }
}
