use super::{ApplicationFuture, INestApplicationContext};
use std::net::SocketAddr;
pub trait INestApplication: Send + Sync {
    type Context: INestApplicationContext;
    type Adapter: ?Sized + Send + Sync;
    type SocketAdapter: ?Sized + Send + Sync;
    type Transport: ?Sized + Send + Sync;
    type ConnectedTransport;
    fn r#use(
        &self,
        middleware: Vec<crate::contracts::middleware::Middleware>,
    ) -> Result<&Self, String>;
    fn enableCors(&self, options: crate::CorsOptions) -> Result<(), String>;
    fn enableCsrfProtection(&self, options: crate::CsrfProtectionOptions) -> Result<&Self, String>;
    fn useSecurityHeaders(&self, options: &crate::SecurityHeadersOptions) -> Result<&Self, String>;
    fn useWebSocketAdapter(
        &self,
        adapter: std::sync::Arc<Self::SocketAdapter>,
    ) -> Result<&Self, String>;
    fn connectMicroservice(
        &self,
        name: &str,
        driver: std::sync::Arc<Self::Transport>,
        options: Option<crate::NestHybridApplicationOptions>,
    ) -> Result<Self::ConnectedTransport, String>;
    fn getMicroservices(&self) -> Vec<Self::ConnectedTransport>;
    fn getHttpServer(&self) -> Option<crate::Instance>;
    fn startAllMicroservices(&self) -> ApplicationFuture<'_, &Self>;
    fn getHttpAdapter(&self) -> std::sync::Arc<Self::Adapter>;
    fn getUrl(&self) -> ApplicationFuture<'_, String>;
    fn setGlobalPrefix(&self, prefix: &str) -> &Self;
    fn enableVersioning(
        &self,
        options: crate::contracts::application_options::VersioningOptions,
    ) -> &Self;
    fn useGlobalGuards(&self, guards: Vec<crate::contracts::guard::Guard>) -> &Self;
    fn useGlobalPipes(&self, pipes: Vec<crate::contracts::pipe::PipeTransform>) -> &Self;
    fn useGlobalInterceptors(
        &self,
        interceptors: Vec<crate::contracts::interceptor::NestInterceptor>,
    ) -> &Self;
    fn useGlobalFilters(
        &self,
        filters: Vec<crate::contracts::exception_filter::ExceptionFilterMetadata>,
    ) -> &Self;
    fn getApplicationContext(&self) -> &Self::Context;
    fn init(&self) -> ApplicationFuture<'_, &Self>;
    fn listenWithCallback<'a>(
        &'a self,
        port: impl ToString,
        host: Option<&'a str>,
        callback: impl FnOnce() + Send + 'a,
    ) -> ApplicationFuture<'a, SocketAddr>
    where
        Self: Sized,
    {
        let port = port.to_string().parse::<u16>().map_err(|e| e.to_string());
        Box::pin(async move {
            let address = match host {
                Some(host) => self.listenWithHost(port?, host).await?,
                None => self.listen(port?).await?,
            };
            callback();
            Ok(address)
        })
    }
    fn listen(&self, port: u16) -> ApplicationFuture<'_, SocketAddr>;
    fn close(&self) -> ApplicationFuture<'_, ()>;

    fn setGlobalPrefixWithOptions(
        &self,
        prefix: &str,
        options: crate::GlobalPrefixOptions,
    ) -> &Self;
    fn listenWithHost<'a>(&'a self, port: u16, host: &'a str) -> ApplicationFuture<'a, SocketAddr>;
}
