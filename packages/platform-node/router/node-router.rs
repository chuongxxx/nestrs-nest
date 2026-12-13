use nest_core::{
    HttpAdapter, NestApplication,
    adapters::{HttpRequest, HttpResponse},
};
/// A router tied to the application route registry. Registration and dispatch
/// share the same metadata, middleware, validation and exception pipeline.
pub struct NodeRouter<'a>(HttpAdapter<'a, NestApplication>);
impl<'a> NodeRouter<'a> {
    pub fn new(app: &'a NestApplication) -> Self {
        Self(HttpAdapter::new(app))
    }
    pub async fn handle(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.0.getInstance().dispatch(request).await
    }
    pub async fn handleError(
        &self,
        request: HttpRequest,
        error: nest_core::HttpError,
    ) -> Result<HttpResponse, String> {
        self.0.getInstance().dispatchBodyError(request, error).await
    }
}
impl<'a> std::ops::Deref for NodeRouter<'a> {
    type Target = HttpAdapter<'a, NestApplication>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
