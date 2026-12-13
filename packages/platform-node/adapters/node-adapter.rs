use crate::router::utils::getRoutingPath;
pub use nest_core::HyperHttpAdapter;
use nest_core::{
    AbstractHttpAdapter,
    adapters::{HttpRequest, HttpSecurityRouteMatchingOptions, ResponseRef, StreamFuture},
    injector::instance_wrapper::Instance,
    router::streaming_body::Readable,
};
struct OriginalTarget(String);

/// Hyper owns framing. The Node platform selects the upstream routing policy.
#[derive(Default)]
pub struct NodeAdapter {
    trust: Option<crate::TrustFunction>,
    parser: Option<crate::QuerystringParser>,
    tls: bool,
}
// Preserve existing Arc::new(NodeAdapter) callers.
#[allow(non_upper_case_globals)]
pub const NodeAdapter: NodeAdapter = NodeAdapter {
    trust: None,
    parser: None,
    tls: false,
};
impl NodeAdapter {
    pub fn new(options: crate::NodeAdapterOptions) -> Result<Self, String> {
        let trust = match options.trustProxy {
            crate::NodeTrustProxy::Disabled => None,
            other => Some(super::configured_request::compileTrust(other)?),
        };
        Ok(Self {
            trust,
            parser: options.querystringParser,
            tls: false,
        })
    }
    pub fn withTls(mut self) -> Self {
        self.tls = true;
        self
    }
}
impl AbstractHttpAdapter for NodeAdapter {
    fn getType(&self) -> &'static str {
        "node"
    }
    fn isRouteOrderSensitive(&self) -> bool {
        false
    }
    fn getSecurityRouteMatchingOptions(&self) -> HttpSecurityRouteMatchingOptions {
        HttpSecurityRouteMatchingOptions {
            ignoreTrailingSlash: true,
            maxParamLength: Some(crate::router::MAX_PARAM_LENGTH),
        }
    }
    fn prepareRequest(&self, req: &mut HttpRequest) -> Result<(), String> {
        if req.extensions.get::<OriginalTarget>().is_none() {
            let mut path = getRoutingPath(&req.path)?;
            if let Some((_, query)) = req.path.split_once('?') {
                path.push('?');
                path.push_str(query)
            }
            if let Some(parse) = &self.parser {
                req.query = parse(req.path.split_once('?').map_or("", |(_, q)| q));
            }
            let original = std::mem::replace(&mut req.path, path);
            let node = super::NodeRequest::resolve(
                req,
                self.trust.as_ref(),
                self.tls,
                HyperHttpAdapter.getRequestHostname(req),
            );
            req.ip = node.ip.clone();
            req.extensions.insert(node);
            req.extensions.insert(OriginalTarget(original));
        }
        Ok(())
    }
    fn getRequestHostname(&self, req: &HttpRequest) -> Option<String> {
        if let Some(node) = super::NodeRequest::fromRequest(req) {
            node.hostname.clone()
        } else {
            HyperHttpAdapter.getRequestHostname(req)
        }
    }
    fn getRequestUrl(&self, req: &HttpRequest) -> String {
        req.extensions
            .get::<OriginalTarget>()
            .map_or_else(|| req.path.clone(), |r| r.0.clone())
    }
    fn normalizePath(&self, path: &str) -> String {
        nest_core::router::legacy_route_converter::LegacyRouteConverter::tryConvert(path, false)
    }
    fn supportsNetworkTransport(&self) -> bool {
        true
    }
    fn stream(&self, response: ResponseRef, body: Readable, status: Option<u16>) -> StreamFuture {
        HyperHttpAdapter.stream(response, body, status)
    }
    fn reply(
        &self,
        response: &ResponseRef,
        body: Option<Instance>,
        status: Option<u16>,
    ) -> Result<(), String> {
        HyperHttpAdapter.reply(response, body, status)
    }
    fn status(&self, response: &ResponseRef, status: u16) -> Result<(), String> {
        HyperHttpAdapter.status(response, status)
    }
    fn end(&self, response: &ResponseRef) -> Result<(), String> {
        HyperHttpAdapter.end(response)
    }
    fn redirect(&self, response: &ResponseRef, status: u16, url: &str) -> Result<(), String> {
        HyperHttpAdapter.redirect(response, status, url)
    }
    fn setHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        HyperHttpAdapter.setHeader(response, name, value)
    }
    fn appendHeader(&self, response: &ResponseRef, name: &str, value: &str) -> Result<(), String> {
        HyperHttpAdapter.appendHeader(response, name, value)
    }
    fn isHeadersSent(&self, response: &ResponseRef) -> bool {
        HyperHttpAdapter.isHeadersSent(response)
    }
}
