use crate::contracts::{http::ResponseRef, instance::Instance};
/// A streaming response may use an adapter without owning a listening server.
pub trait HttpResponseWriter: Send + Sync {
    fn reply(
        &self,
        response: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String>;
    fn end(&self, response: &ResponseRef) -> Result<(), String>;
    fn isHeadersSent(&self, response: &ResponseRef) -> bool;
    fn isDestroyed(&self, _response: &ResponseRef) -> bool {
        false
    }
    /// Drivers with connection abort support must override this so a
    /// truncated file is never presented as a successful complete transfer.
    fn destroy(&self, response: &ResponseRef) -> Result<(), String> {
        self.end(response)
    }
}

use crate::HttpError;
use crate::HttpRequest;
use crate::contracts::{
    http::HttpBodyParserOptions, interceptor::InterceptorFuture, middleware::Middleware,
};
use crate::interfaces::ApplicationFuture;
use std::{future::Future, pin::Pin, sync::Arc};
pub type HttpHandler =
    Arc<dyn Fn(Arc<HttpRequest>, ResponseRef) -> InterceptorFuture + Send + Sync>;
pub type HttpCallbackFuture = Pin<Box<dyn Future<Output = Result<(), HttpError>> + Send>>;
pub type HttpFallback =
    Arc<dyn Fn(Arc<HttpRequest>, ResponseRef) -> HttpCallbackFuture + Send + Sync>;
pub type HttpErrorHandler =
    Arc<dyn Fn(HttpError, Arc<HttpRequest>, ResponseRef) -> HttpCallbackFuture + Send + Sync>;
pub type HttpViewRenderer =
    Arc<dyn Fn(String, Instance) -> ApplicationFuture<'static, String> + Send + Sync>;

macro_rules! http_methods {
    ($($name:ident => $verb:literal),* $(,)?) => {$(
        fn $name(&self, path: Option<&str>, handler: HttpHandler) -> Result<(), String> {
            self.registerRoute($verb, path.unwrap_or("/"), handler)
        }
    )*};
}
macro_rules! register_http_methods {
    () => {
        http_methods! {
            get => "GET", post => "POST", head => "HEAD", delete => "DELETE", put => "PUT",
            patch => "PATCH", propfind => "PROPFIND", proppatch => "PROPPATCH", mkcol => "MKCOL",
            copy => "COPY", r#move => "MOVE", lock => "LOCK", unlock => "UNLOCK", all => "ALL",
            options => "OPTIONS", search => "SEARCH", query => "QUERY",
        }
    };
}
pub trait HttpServer: HttpResponseWriter {
    type StaticAssetsOptions;
    type ServerInstance: ?Sized + Send + Sync;
    fn getInstance(&self) -> Arc<Self::ServerInstance>;
    fn registerRoute(&self, method: &str, path: &str, handler: HttpHandler) -> Result<(), String>;
    register_http_methods!();
    fn r#use(&self, middleware: Middleware) -> Result<(), String>;
    fn useAt(&self, path: &str, middleware: Middleware) -> Result<(), String> {
        self.createMiddlewareFactory("ALL")(path, middleware)
    }
    fn createMiddlewareFactory(
        &self,
        method: &str,
    ) -> Box<dyn Fn(&str, Middleware) -> Result<(), String> + '_>;
    fn applyVersionFilter(
        &self,
        handler: Middleware,
        versions: Vec<Option<String>>,
        options: crate::VersioningOptions,
    ) -> Middleware;
    fn useBodyParser(&self, options: HttpBodyParserOptions) -> Result<(), String>;
    fn registerParserMiddleware(&self, options: HttpBodyParserOptions) -> Result<(), String> {
        self.useBodyParser(options)
    }
    fn listen<'a>(
        &'a self,
        port: u16,
        host: Option<&'a str>,
    ) -> ApplicationFuture<'a, std::net::SocketAddr>;
    fn status(&self, response: &ResponseRef, status: u16) -> Result<(), String>;
    fn redirect(&self, response: &ResponseRef, status: u16, url: &str) -> Result<(), String>;
    fn setHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String>;
    fn setCookie(
        &self,
        response: &ResponseRef,
        name: &str,
        value: &str,
        options: &crate::CookieSerializeOptions,
    ) -> Result<(), String>;
    fn clearCookie(
        &self,
        response: &ResponseRef,
        name: &str,
        options: &crate::CookieSerializeOptions,
    ) -> Result<(), String>;
    fn setErrorHandler(&self, handler: Option<HttpErrorHandler>) -> Result<(), String>;
    fn setNotFoundHandler(&self, handler: Option<HttpFallback>) -> Result<(), String>;
    fn setViewEngine(&self, engine: HttpViewRenderer) -> Result<(), String>;
    fn setBaseViewsDir(&self, directory: std::path::PathBuf) -> Result<(), String>;
    fn render<'a>(
        &'a self,
        response: &'a ResponseRef,
        view: &'a str,
        model: Instance,
    ) -> ApplicationFuture<'a, ()>;
    fn useStaticAssets(
        &self,
        root: &std::path::Path,
        options: Self::StaticAssetsOptions,
    ) -> Result<(), String>;
    fn getRequestMethod(&self, request: &HttpRequest) -> String;
    fn getRequestUrl(&self, request: &HttpRequest) -> String;
    fn getRequestHostname(&self, request: &HttpRequest) -> Option<String>;
    fn enableCors(&self, options: crate::CorsOptions) -> Result<(), String>;
    /// The prefix is reserved by the common API. Drivers may use it when
    /// mounting their own CORS implementation.
    fn enableCorsWithPrefix(
        &self,
        options: crate::CorsOptions,
        _prefix: Option<&str>,
    ) -> Result<(), String> {
        self.enableCors(options)
    }
    fn setOnRequestHook(&self, _hook: Option<RequestHook>) {}
    fn registerSecurityHook(&self, hook: SecurityRequestHook) -> Result<(), String>;
    fn getHttpServer(&self) -> Option<Instance>;
    /// Create the server before route registration, without binding a port.
    fn initHttpServer(&self, options: &crate::NestApplicationOptions);
    fn init(&self) -> ApplicationFuture<'_, ()>;
    fn beforeClose(&self) -> ApplicationFuture<'_, ()>;
    fn close(&self) -> ApplicationFuture<'_, ()>;
    fn getType(&self) -> &'static str;
    fn normalizePath(&self, path: &str) -> String {
        crate::internal::normalizePath(path)
    }
    fn isRouteOrderSensitive(&self) -> bool;
    fn getRouteMatchingOptions(&self) -> HttpRouteMatchingOptions;
    fn getSecurityRouteMatchingOptions(&self) -> HttpSecurityRouteMatchingOptions;
}
pub type RequestHook = Arc<
    dyn for<'a> Fn(
            &'a HttpRequest,
            ResponseRef,
        ) -> Pin<Box<dyn Future<Output = Result<(), HttpError>> + Send + 'a>>
        + Send
        + Sync,
>;

pub use RequestHook as SecurityRequestHook;
pub type RouteMatchingOptions = HttpRouteMatchingOptions;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HttpRouteMatchingOptions {
    pub caseSensitive: bool,
    pub caseSensitiveParamSuffix: bool,
    pub removesTrailingSlash: bool,
    pub useSemicolonDelimiter: bool,
}
impl Default for HttpRouteMatchingOptions {
    fn default() -> Self {
        Self {
            caseSensitive: true,
            caseSensitiveParamSuffix: false,
            removesTrailingSlash: false,
            useSemicolonDelimiter: false,
        }
    }
}
/// Additional routing facts used by Core dispatch and security exclusions.
/// These constraints also apply to security exclusions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HttpSecurityRouteMatchingOptions {
    pub ignoreTrailingSlash: bool,
    pub maxParamLength: Option<usize>,
}

#[cfg(test)]
mod tests {
    use super::*;
    struct RouteRecorder(std::sync::Mutex<Vec<(String, String)>>);
    impl RouteRecorder {
        fn registerRoute(&self, method: &str, path: &str, _: HttpHandler) -> Result<(), String> {
            self.0.lock().unwrap().push((method.into(), path.into()));
            Ok(())
        }
        register_http_methods!();
    }
    #[test]
    fn http_methods_preserve_explicit_paths_and_default_to_root() {
        let recorder = RouteRecorder(Default::default());
        let handler: HttpHandler = Arc::new(|_, _| panic!("registration must not call handler"));
        for (method, verb) in [
            (
                RouteRecorder::get
                    as fn(&RouteRecorder, Option<&str>, HttpHandler) -> Result<(), String>,
                "GET",
            ),
            (RouteRecorder::post, "POST"),
            (RouteRecorder::head, "HEAD"),
            (RouteRecorder::delete, "DELETE"),
            (RouteRecorder::put, "PUT"),
            (RouteRecorder::patch, "PATCH"),
            (RouteRecorder::propfind, "PROPFIND"),
            (RouteRecorder::proppatch, "PROPPATCH"),
            (RouteRecorder::mkcol, "MKCOL"),
            (RouteRecorder::copy, "COPY"),
            (RouteRecorder::r#move, "MOVE"),
            (RouteRecorder::lock, "LOCK"),
            (RouteRecorder::unlock, "UNLOCK"),
            (RouteRecorder::all, "ALL"),
            (RouteRecorder::options, "OPTIONS"),
            (RouteRecorder::search, "SEARCH"),
            (RouteRecorder::query, "QUERY"),
        ] {
            for path in [None, Some("/pages/:id")] {
                method(&recorder, path, handler.clone()).unwrap();
                assert_eq!(
                    recorder.0.lock().unwrap().pop(),
                    Some((verb.into(), path.unwrap_or("/").into()))
                );
            }
        }
    }
}
