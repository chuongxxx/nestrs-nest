use super::{configured_request::firstValue, utils::getHostname};
use crate::TrustFunction;
use nest_core::adapters::HttpRequest;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct NodeRequest {
    pub ip: Option<String>,
    pub ips: Vec<String>,
    pub protocol: String,
    pub hostname: Option<String>,
    pub path: String,
}
impl NodeRequest {
    pub fn fromRequest(req: &HttpRequest) -> Option<Arc<Self>> {
        req.extensions.get::<Self>()
    }
    pub fn secure(&self) -> bool {
        self.protocol == "https"
    }
    pub fn get<'a>(req: &'a HttpRequest, name: &str) -> Option<&'a str> {
        if name.eq_ignore_ascii_case("referrer") || name.eq_ignore_ascii_case("referer") {
            req.header("referrer").or_else(|| req.header("referer"))
        } else {
            req.header(&name.to_ascii_lowercase())
        }
    }
    pub fn header<'a>(req: &'a HttpRequest, name: &str) -> Option<&'a str> {
        Self::get(req, name)
    }
    pub fn is(req: &HttpRequest, types: &[&str]) -> crate::body_parser::TypeMatch {
        crate::body_parser::matchRequestType(req, types)
    }
    pub(crate) fn resolve(
        req: &HttpRequest,
        trust: Option<&TrustFunction>,
        tls: bool,
        hostname: Option<String>,
    ) -> Self {
        let mut ip = req.ip.clone();
        let mut ips = Vec::new();
        let mut protocol = if tls { "https" } else { "http" }.to_owned();
        let mut hostname = hostname;
        if let (Some(trust), Some(peer)) = (trust, ip.as_deref()) {
            if trust(peer, 0) {
                let forwarded = req
                    .headerValues("x-forwarded-for")
                    .flat_map(|line| line.split(','))
                    .map(str::trim)
                    .filter(|a| !a.is_empty())
                    .collect::<Vec<_>>();
                for (hop, addr) in forwarded.into_iter().rev().enumerate() {
                    if hop > 0 && !trust(ip.as_deref().unwrap(), hop) {
                        break;
                    }
                    ips.push(addr.to_owned());
                    ip = Some(addr.to_owned());
                }
                ips.reverse();
                if let Some(proto) = req.header("x-forwarded-proto").filter(|v| !v.is_empty()) {
                    protocol = firstValue(proto).into();
                }
                if let Some(host) = req.header("x-forwarded-host").filter(|v| !v.is_empty()) {
                    hostname = getHostname(Some(firstValue(host))).map(str::to_owned);
                }
            }
        }
        Self {
            ip,
            ips,
            protocol,
            hostname,
            path: req.path.split('?').next().unwrap().into(),
        }
    }
}

use nest_core::{
    AbstractHttpAdapter, HyperHttpAdapter,
    adapters::{HttpValue, ResponseRef},
};
use std::collections::BTreeMap;
/// Request-aware response helpers for middleware and manual handlers.
pub struct NodeResponse<'a> {
    pub req: &'a HttpRequest,
    pub res: &'a ResponseRef,
    pub locals: BTreeMap<String, HttpValue>,
}
impl<'a> NodeResponse<'a> {
    pub fn new(req: &'a HttpRequest, res: &'a ResponseRef) -> Self {
        Self {
            req,
            res,
            locals: BTreeMap::new(),
        }
    }
    pub fn sendStatus(&self, status: u16) -> Result<(), String> {
        let message = reason(status)?;
        HyperHttpAdapter.setHeader(self.res, "content-type", "text/plain; charset=utf-8")?;
        self.finish(status, message)
    }
    fn finish(&self, status: u16, text: String) -> Result<(), String> {
        if HyperHttpAdapter
            .getHeader(self.res, "transfer-encoding")
            .is_none()
        {
            HyperHttpAdapter.setHeader(self.res, "content-length", &text.len().to_string())?;
        }
        let body = if self.req.method == "HEAD" {
            None
        } else {
            Some(Arc::new(HttpValue::String(text))
                as nest_core::injector::instance_wrapper::Instance)
        };
        HyperHttpAdapter.reply(self.res, body, Some(status))
    }
    pub fn redirect(&self, status: u16, url: &str) -> Result<(), String> {
        let message = reason(status)?;
        let mut location = String::new();
        for (i, &b) in url.as_bytes().iter().enumerate() {
            let percent = b == b'%'
                && !url
                    .as_bytes()
                    .get(i + 1..i + 3)
                    .is_some_and(|v| v.iter().all(u8::is_ascii_hexdigit));
            if !b.is_ascii_graphic() || b"\"<>^{}|".contains(&b) || b == 96 || percent {
                location.push_str(&format!("%{b:02X}"));
            } else {
                location.push(b as char)
            }
        }
        let text = match preferredRedirectType(self.req.header("accept")) {
            Some("html") => {
                HyperHttpAdapter.setHeader(self.res, "content-type", "text/html; charset=utf-8")?;
                format!(
                    "<!DOCTYPE html><head><title>{message}</title></head><body><p>{message}. Redirecting to {}</p></body>",
                    escapeHtml(&location)
                )
            }
            Some(_) => {
                HyperHttpAdapter.setHeader(
                    self.res,
                    "content-type",
                    "text/plain; charset=utf-8",
                )?;
                format!("{message}. Redirecting to {location}")
            }
            None => String::new(),
        };
        HyperHttpAdapter.setHeader(self.res, "location", &location)?;
        let mut vary = HyperHttpAdapter
            .getHeader(self.res, "vary")
            .unwrap_or_default()
            .join(", ");
        if !vary
            .split(',')
            .map(str::trim)
            .any(|v| v == "*" || v.eq_ignore_ascii_case("accept"))
        {
            if !vary.is_empty() {
                vary.push_str(", ")
            }
            vary.push_str("Accept");
            HyperHttpAdapter.setHeader(self.res, "vary", &vary)?;
        }
        self.finish(status, text)
    }
}
fn reason(status: u16) -> Result<String, String> {
    let code = hyper::StatusCode::from_u16(status).map_err(|e| e.to_string())?;
    Ok(code
        .canonical_reason()
        .map(str::to_owned)
        .unwrap_or_else(|| status.to_string()))
}
pub fn escapeHtml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
pub fn preferredRedirectType(accept: Option<&str>) -> Option<&'static str> {
    let Some(header) = accept.filter(|v| !v.is_empty()) else {
        return Some("text");
    };
    let mut best = [None, None];
    for (order, range) in header.split(',').enumerate() {
        let lower = range.to_ascii_lowercase();
        let mut parts = lower.split(';');
        let media = parts.next()?.trim();
        let q = parts
            .find_map(|v| v.trim().strip_prefix("q="))
            .map_or(1., |s| s.trim().parse::<f64>().unwrap_or(0.));
        for (i, specific) in ["text/plain", "text/html"].into_iter().enumerate() {
            let score = match media {
                "*/*" => 0,
                "text/*" => 1,
                v if v == specific => 2,
                _ => continue,
            };
            if best[i].is_none_or(|(_, rank, _)| score > rank) {
                best[i] = Some((if q > 0. { q } else { 0. }, score, std::cmp::Reverse(order)));
            }
        }
    }
    if best[1] > best[0] && best[1]?.0 > 0. {
        Some("html")
    } else {
        best[0].filter(|r| r.0 > 0.).map(|_| "text")
    }
}

#[derive(Default)]
pub struct NodeSendFileOptions {
    pub root: Option<std::path::PathBuf>,
    pub headers: Option<nest_core::adapters::StaticHeaders>,
    pub assets: nest_core::StaticAssetsOptions,
}
impl NodeResponse<'_> {
    pub fn send(&self, text: impl Into<String>) -> Result<(), String> {
        let status = self.res.lock().unwrap().status.unwrap_or(200);
        super::utils::setTextContentType(self.res, "text/plain; charset=utf-8")?;
        self.finish(status, text.into())
    }
    pub fn onClose(&self, listener: impl FnOnce() + Send + 'static) {
        super::utils::onResponseClose(self.req, listener)
    }
    pub async fn sendFile(
        &self,
        path: impl AsRef<std::path::Path>,
        options: NodeSendFileOptions,
    ) -> Result<(), nest_core::HttpError> {
        use nest_core::{HttpError, adapters::middlewareWithHeaders};
        use std::path::Component;
        let path = path.as_ref();
        if path.as_os_str().is_empty() {
            return Err(HttpError::new(
                400,
                "path argument is required to res.sendFile",
            ));
        }
        let (root, relative) = match options.root {
            Some(root) => (root, path.to_owned()),
            None if path.is_absolute() && path.file_name().is_some() => (
                path.parent().unwrap().to_path_buf(),
                path.file_name().unwrap().into(),
            ),
            _ => {
                return Err(HttpError::new(
                    400,
                    "path must be absolute or specify root to res.sendFile",
                ));
            }
        };
        let mut target = String::new();
        for part in relative.components() {
            let Component::Normal(part) = part else {
                return Err(HttpError::new(403, "Forbidden"));
            };
            target.push('/');
            for byte in part
                .to_str()
                .ok_or_else(|| HttpError::new(400, "Invalid file name"))?
                .bytes()
            {
                if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                    target.push(byte as char)
                } else {
                    target.push_str(&format!("%{byte:02X}"))
                }
            }
        }
        let mut request = self.req.clone();
        request.path = target;
        if request.method != "HEAD" {
            request.method = "GET".into()
        }
        let mut assets = options.assets;
        assets.mountPath = "/".into();
        assets.indexFile = None;
        let middleware = tokio::task::spawn_blocking(move || {
            middlewareWithHeaders(
                &root,
                assets,
                Some(vec![]),
                Arc::new(HyperHttpAdapter),
                options.headers,
            )
        })
        .await
        .map_err(|_| HttpError::Unknown("asset mount failed".into()))?
        .map_err(|_| HttpError::new(404, "Not Found"))?;
        middleware(
            Arc::new(request),
            self.res.clone(),
            Arc::new(|| Box::pin(async { Err(HttpError::new(404, "Not Found")) })),
        )
        .await
    }
}
impl NodeResponse<'_> {
    pub async fn sendStream(
        &self,
        body: &nest_core::router::streaming_body::StreamingBody,
    ) -> Result<(), String> {
        use nest_core::router::streaming_body::{openStreamingBody, toReadable, toResponseChunk};
        let validated = super::utils::toWritableChunks(body, "res.send()")?;
        let mut source = openStreamingBody(&validated)?;
        let Some(first) = source.next().await? else {
            return HyperHttpAdapter.end(self.res);
        };
        let bytes = toResponseChunk(first)?;
        let readable = toReadable(source, bytes).untilClosed(self.req.cancellation());
        HyperHttpAdapter
            .stream(self.res.clone(), readable, None)
            .await
    }
}
