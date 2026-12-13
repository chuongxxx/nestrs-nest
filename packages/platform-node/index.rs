#![forbid(unsafe_code)]
#![allow(non_snake_case)]

#[path = "adapters/index.rs"]
pub mod adapters;
#[path = "body-parser/body-parser.rs"]
pub mod body_parser;
#[path = "multer/index.rs"]
pub mod multer;
pub use multer::*;
#[path = "router/index.rs"]
pub mod router;
pub use router::NodeRouter;
#[path = "interfaces/index.rs"]
pub mod interfaces;
pub use interfaces::*;
#[path = "views/view-renderer.rs"]
pub mod views;
pub use adapters::node_request::{NodeResponse, NodeSendFileOptions};
pub use adapters::{HyperHttpAdapter, NodeAdapter, NodeRequest};
pub use bytes::Bytes;
pub use http_body_util::BodyExt;
pub use hyper::{Request, Response};
pub use nest_core::{HttpBoundAddress, HttpListenTarget, HttpListenerInfo, HttpServerOptions};
#[cfg(feature = "tls")]
pub use tokio_rustls::rustls;

use nest_core::{
    NestApplication, NestFactory, NestFactoryOptions,
    interfaces::module_definition_interface::IntoModuleDefinition,
};
use std::sync::Arc;

pub async fn create<Kind>(
    module: impl IntoModuleDefinition<Kind>,
    options: NestFactoryOptions,
) -> Result<NestApplication, String> {
    NestFactory::create(module, options, Arc::new(NodeAdapter)).await
}

pub async fn createWithOptions<Kind>(
    module: impl IntoModuleDefinition<Kind>,
    options: NestFactoryOptions,
    adapter: NodeAdapterOptions,
) -> Result<NestApplication, String> {
    NestFactory::create(module, options, Arc::new(NodeAdapter::new(adapter)?)).await
}

#[cfg(feature = "tls")]
pub async fn createHttps<Kind>(
    module: impl IntoModuleDefinition<Kind>,
    options: NestFactoryOptions,
    config: Arc<rustls::ServerConfig>,
) -> Result<NestApplication, String> {
    use nest_core::adapters::http_server::NativeHttpStream;
    use tokio_rustls::TlsAcceptor;

    let app = NestFactory::create(module, options, Arc::new(NodeAdapter.withTls())).await?;
    let acceptor = TlsAcceptor::from(config);
    app.getApplicationContext()
        .applicationConfig()
        .setTcpHandshake(Arc::new(move |socket| {
            let acceptor = acceptor.clone();
            Box::pin(async move {
                let secured = acceptor.accept(socket).await?;
                Ok(Box::new(secured) as Box<dyn NativeHttpStream>)
            })
        }))?;
    Ok(app)
}
