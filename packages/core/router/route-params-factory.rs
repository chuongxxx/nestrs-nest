use crate::{
    adapters::{HttpRequest, HttpValue, ResponseRef},
    helpers::cookies::{
        cookie_signer::CookieSigner,
        request_cookies::{getRequestCookies, getRequestSignedCookie, getRequestSignedCookies},
    },
    injector::instance_wrapper::Instance,
    pipes::params_token_factory::RouteParamtypes,
};
use std::{collections::BTreeMap, sync::Arc};
pub type NextCallback = Arc<dyn Fn() + Send + Sync>;
/// Native error-aware route continuation. It is request-local, one-shot and
/// expires when the route execution ends. Legacy NextCallback delegates to it.
#[derive(Clone)]
pub struct NextControl(Arc<std::sync::Mutex<NextAction>>);
#[derive(Clone)]
pub(crate) enum NextAction {
    Active,
    Continue,
    Error(crate::exceptions::base_exception_filter::HttpError),
    Duplicate,
    Closed,
}
impl NextControl {
    pub(crate) fn new() -> Self {
        Self(Arc::new(std::sync::Mutex::new(NextAction::Active)))
    }
    fn request(&self, action: NextAction) -> Result<(), String> {
        let mut state = self.0.lock().unwrap();
        match &*state {
            NextAction::Active => {
                *state = action;
                Ok(())
            }
            NextAction::Closed => Err("route continuation expired".into()),
            _ => {
                *state = NextAction::Duplicate;
                Err("route continuation called twice".into())
            }
        }
    }
    pub fn next(&self) -> Result<(), String> {
        self.request(NextAction::Continue)
    }
    pub fn fail(
        &self,
        error: crate::exceptions::base_exception_filter::HttpError,
    ) -> Result<(), String> {
        self.request(NextAction::Error(error))
    }
    pub(crate) fn take(&self) -> NextAction {
        std::mem::replace(&mut *self.0.lock().unwrap(), NextAction::Closed)
    }
    pub(crate) fn callback(&self) -> NextCallback {
        let control = self.clone();
        Arc::new(move || {
            let _ = control.next();
        })
    }
}
#[derive(Default)]
pub struct RouteParamsFactory {
    config: Option<Arc<crate::ApplicationConfig>>,
}
/// Preserve the original stateless expression for callers without an application.
#[allow(non_upper_case_globals)]
pub const RouteParamsFactory: RouteParamsFactory = RouteParamsFactory { config: None };
impl RouteParamsFactory {
    pub fn new(config: Option<Arc<crate::ApplicationConfig>>) -> Self {
        Self { config }
    }

    pub fn exchangeKeyForValue(
        &self,
        key: RouteParamtypes,
        data: Option<&str>,
        req: &Arc<HttpRequest>,
        res: &ResponseRef,
        next: &NextCallback,
    ) -> Result<Instance, String> {
        let signer = self
            .config
            .as_ref()
            .and_then(|config| config.getCookieSigner());
        self.exchangeKeyForValueWithSigner(key, data, req, res, next, signer.as_deref())
    }
    pub fn exchangeKeyForValueWithSigner(
        &self,
        key: RouteParamtypes,
        data: Option<&str>,
        req: &Arc<HttpRequest>,
        res: &ResponseRef,
        next: &NextCallback,
        signer: Option<&CookieSigner>,
    ) -> Result<Instance, String> {
        use RouteParamtypes::*;
        let data = data.filter(|s| !s.is_empty());
        fn pick(map: &BTreeMap<String, HttpValue>, key: Option<&str>) -> HttpValue {
            key.map_or_else(
                || HttpValue::Object(map.clone()),
                |k| map.get(k).cloned().unwrap_or(HttpValue::Null),
            )
        }
        let value = match key {
            Request => return Ok(req.clone()),
            Response => return Ok(res.clone()),
            Next => return Ok(Arc::new(next.clone())),
            SseSignal => return Ok(Arc::new(req.cancellation())),
            Body => match data {
                None => req.body.clone(),
                Some(key) => match getBodyProperty(req, key) {
                    Some(BodyProperty::Value(value)) => value,
                    Some(BodyProperty::CodeUnit(unit)) => return Ok(Arc::new(unit)),
                    None => HttpValue::Null,
                },
            },
            RawBody => HttpValue::Bytes(req.rawBody.clone()),
            Param => pick(&req.params, data),
            Query => pick(&req.query, data),
            Host => pick(&req.hosts, data),
            Headers => {
                let mut merged = BTreeMap::<String, Vec<String>>::new();
                for (name, values) in &req.headers {
                    merged
                        .entry(name.to_ascii_lowercase())
                        .or_default()
                        .extend(values.iter().cloned());
                }
                let m = merged
                    .into_iter()
                    .map(|(name, values)| {
                        let value = if values.len() == 1 {
                            HttpValue::String(values.into_iter().next().unwrap())
                        } else {
                            HttpValue::Array(values.into_iter().map(HttpValue::String).collect())
                        };
                        (name, value)
                    })
                    .collect();
                pick(&m, data.map(str::to_ascii_lowercase).as_deref())
            }
            Session => req.getSession().unwrap_or(HttpValue::Null),
            // FILE uses a request property, never a search through multipart fields.
            // FILES always returns the complete transport-provided collection.
            File => match data.unwrap_or("file") {
                "file" => req.file.clone(),
                "files" => req.files.clone(),
                name => req
                    .uploadProperties
                    .get(name)
                    .cloned()
                    .or_else(|| match name {
                        "body" => Some(req.body.clone()),
                        "rawBody" => Some(HttpValue::Bytes(req.rawBody.clone())),
                        "method" => Some(HttpValue::from(req.method.as_str())),
                        "url" => Some(HttpValue::String(req.url())),
                        "originalUrl" => Some(HttpValue::String(req.path.clone())),
                        "ip" => req.ip.clone().map(HttpValue::String),
                        "params" => Some(HttpValue::Object(req.params.clone())),
                        "query" => Some(HttpValue::Object(req.query.clone())),
                        "hosts" => Some(HttpValue::Object(req.hosts.clone())),
                        "session" => req.getSession(),
                        _ => None,
                    }),
            }
            .unwrap_or(HttpValue::Null),
            Files => req.files.clone().unwrap_or(HttpValue::Null),
            Ip => req
                .ip
                .clone()
                .map(HttpValue::String)
                .unwrap_or(HttpValue::Null),
            Cookies => {
                let cookies = getRequestCookies(req)
                    .iter()
                    .map(|(k, v)| (k.clone(), HttpValue::String(v.clone())))
                    .collect();
                pick(&cookies, data)
            }
            SignedCookies => match data {
                Some(name) => getRequestSignedCookie(req, name, signer)?.unwrap_or(HttpValue::Null),
                None => HttpValue::Object(getRequestSignedCookies(req, signer)?),
            },
            Custom => {
                return Err("custom parameter requires a registered CustomParamFactory".into());
            }
        };
        Ok(Arc::new(value))
    }
}

/// Explicit properties supplied by a class-aware parser. Never consult them
/// for buffers, arrays or primitives, including prototype-looking keys.
pub struct BodyPrototype(pub BTreeMap<String, HttpValue>);
#[derive(Debug, PartialEq)]
pub enum BodyProperty {
    Value(HttpValue),
    /// One JavaScript string index can select half of a surrogate pair.
    CodeUnit(u16),
}
pub fn getBodyProperty(req: &HttpRequest, key: &str) -> Option<BodyProperty> {
    if let Some(value) = req.body.property(key) {
        return Some(BodyProperty::Value(value));
    }
    match &req.body {
        HttpValue::Object(_) => req
            .extensions
            .get::<BodyPrototype>()?
            .0
            .get(key)
            .cloned()
            .map(BodyProperty::Value),
        HttpValue::String(s) => {
            let index = key.parse::<usize>().ok().filter(|i| i.to_string() == key)?;
            s.encode_utf16().nth(index).map(BodyProperty::CodeUnit)
        }
        _ => None,
    }
}
