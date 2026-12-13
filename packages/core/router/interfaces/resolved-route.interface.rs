use crate::router::{
    interfaces::exceptions_filter_interface::ExceptionFilterMetadata,
    route_conflict_detector::RoutePattern, router_execution_context::HandlerMetadata,
};
use std::sync::Arc;
/// Typed business-handler callback in the native route descriptor. The Core
/// dispatcher composes host/version filters, DI and the execution pipeline.
pub type ResolvedRouteHandler = crate::router::router_execution_context::HandlerCallback;
pub type HostCaptures = std::collections::BTreeMap<String, crate::adapters::HttpValue>;
type MatchHost = dyn Fn(&str) -> Result<Option<HostCaptures>, String> + Send + Sync;
/// Custom callbacks compare by identity. Compiled expressions compare by
/// source and canonical flags, even across independent controller registrations.
#[derive(Clone)]
pub struct HostMatcher(Arc<MatchHost>, Option<Arc<(String, String)>>, HostOrigin);
#[derive(Clone)]
enum HostOrigin {
    Predicate,
    Pattern(Arc<str>),
    Any(Arc<[HostMatcher]>),
}
#[derive(Clone, Copy)]
pub(crate) enum HostValue<'a> {
    Pattern(&'a str),
    Matcher(&'a HostMatcher),
}
impl HostMatcher {
    pub fn new(
        matcher: impl Fn(&str) -> Result<Option<HostCaptures>, String> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(matcher), None, HostOrigin::Predicate)
    }
    pub fn pattern(host: &str) -> Result<Self, String> {
        use super::super::router_explorer::RouterExplorer;
        let pattern = RouterExplorer::compileHost(Some(host))?;
        let value: Arc<str> = Arc::from(host);
        let key = value.clone();
        Ok(Self(
            Arc::new(move |name| {
                RouterExplorer::matchPattern(Some(&value), pattern.as_ref(), Some(name))
            }),
            None,
            HostOrigin::Pattern(key),
        ))
    }
    pub fn any(values: impl IntoIterator<Item = Self>) -> Self {
        let values: Arc<[Self]> = values.into_iter().collect();
        let key = values.clone();
        Self(
            Arc::new(move |name| {
                for value in values.iter() {
                    if let Some(captures) = value.matches(name)? {
                        return Ok(Some(captures));
                    }
                }
                Ok(None)
            }),
            None,
            HostOrigin::Any(key),
        )
    }
    fn collectValues<'a>(&'a self, out: &mut Vec<HostValue<'a>>) {
        match &self.2 {
            HostOrigin::Predicate => out.push(HostValue::Matcher(self)),
            HostOrigin::Pattern(s) => out.push(HostValue::Pattern(s)),
            HostOrigin::Any(items) => {
                for item in items.iter() {
                    item.collectValues(out)
                }
            }
        }
    }
    pub fn regex(source: &str, flags: &str) -> Result<Self, String> {
        let canonical: String = "dgimsuy".chars().filter(|c| flags.contains(*c)).collect();
        if canonical.len() != flags.len() {
            return Err("unsupported or duplicate host regex flag".into());
        }
        let expression =
            regress::Regex::with_flags(source, flags).map_err(|error| error.to_string())?;
        let sticky = flags.contains('y');
        let global = flags.contains('g');
        let key = Arc::new((source.to_owned(), canonical));
        let matcher = move |hostname: &str| -> Result<Option<HostCaptures>, String> {
            let Some(captures) = expression.find(hostname) else {
                return Ok(None);
            };
            if sticky && captures.range().start != 0 {
                return Ok(None);
            }
            let mut values = HostCaptures::new();
            // String.match with g returns whole matches and no groups.
            if !global {
                for (name, range) in captures.named_groups() {
                    if let Some(range) = range {
                        values.insert(
                            name.into(),
                            crate::adapters::HttpValue::String(hostname[range].into()),
                        );
                    }
                }
            }
            Ok(Some(values))
        };
        Ok(Self(Arc::new(matcher), Some(key), HostOrigin::Predicate))
    }
    pub fn matches(&self, hostname: &str) -> Result<Option<HostCaptures>, String> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (self.0)(hostname)))
            .map_err(|_| "host matcher panicked".to_owned())?
    }
    pub(crate) fn sameMatcher(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || (self.1.is_some() && self.1 == other.1)
    }
}
#[derive(Clone)]
pub struct ResolvedRoute {
    pub method: String,
    pub path: String,
    pub rawPath: Option<String>,
    /// Nest captures the hook while registering the handler.
    pub(crate) routeHook: Option<crate::adapters::RouteTriggeredHook>,
    pub host: Option<String>,
    pub(crate) hostList: Option<Arc<[(String, Option<RoutePattern>)]>>,
    pub(crate) controllerName: Option<String>,
    pub version: Option<Vec<Option<String>>>,
    pub methodVersion: Option<Vec<Option<String>>>,
    pub controllerVersion: Option<Vec<Option<String>>>,
    /// Present for discovered controller routes; absent for manual routes.
    pub instanceWrapper: Option<Arc<crate::injector::instance_wrapper::InstanceWrapper>>,
    pub(crate) controllerModule: Option<crate::ModuleRef>,
    pub methodName: String,
    pub(crate) graphEntrypoint: Option<(
        String,
        crate::inspector::interfaces::entrypoint_interface::Entrypoint,
    )>,
    pub handler: Arc<HandlerMetadata>,
    pub filters: Vec<ExceptionFilterMetadata>,
    pub(crate) pattern: RoutePattern,
    pub(crate) hostPattern: Option<RoutePattern>,
    pub(crate) hostMatcher: Option<HostMatcher>,
}
impl ResolvedRoute {
    /// Read metadata from the exact registered controller, including when
    /// multiple modules use the same controller type.
    pub fn methodMetadata(&self, key: &str) -> Option<nest_common::MetadataValue> {
        self.instanceWrapper
            .as_ref()?
            .native_metadata_value(key, Some(&self.methodName))
    }
    pub fn controllerMetadata(&self, key: &str) -> Option<nest_common::MetadataValue> {
        self.instanceWrapper
            .as_ref()?
            .native_metadata_value(key, None)
    }

    /// Adapter inspection may distinguish declared host patterns and typed
    /// predicates without depending on the internal compiled path grammar.
    pub fn getHostMatcher(&self) -> Option<&HostMatcher> {
        self.hostMatcher.as_ref()
    }
    pub fn targetCallback(&self) -> &ResolvedRouteHandler {
        &self.handler.handler
    }

    pub fn withControllerName(mut self, name: impl Into<String>) -> Self {
        self.controllerName = Some(name.into());
        self
    }
    pub fn withHosts(mut self, hosts: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut seen = std::collections::HashSet::new();
        let mut list = Vec::new();
        for host in hosts {
            if seen.insert(host.clone()) {
                let pattern =
                    super::super::router_explorer::RouterExplorer::compileHost(Some(&host))?;
                list.push((host, pattern));
            }
        }
        self.hostList = Some(list.into());
        self.host = None;
        self.hostPattern = None;
        self.hostMatcher = None;
        Ok(self)
    }
    pub fn hosts(&self) -> impl Iterator<Item = &str> {
        self.host.iter().map(String::as_str).chain(
            self.hostList
                .iter()
                .flat_map(|list| list.iter().map(|(s, _)| s.as_str())),
        )
    }
    pub(crate) fn hostValues(&self) -> Option<Vec<HostValue<'_>>> {
        if let Some(matcher) = &self.hostMatcher {
            let mut values = vec![];
            matcher.collectValues(&mut values);
            return Some(values);
        }
        (self.host.is_some() || self.hostList.is_some())
            .then(|| self.hosts().map(HostValue::Pattern).collect())
    }
    pub fn withHostMatcher(mut self, matcher: HostMatcher) -> Self {
        self.hostList = None;
        self.hostMatcher = Some(matcher);
        self.host = None;
        self.hostPattern = None;
        self
    }
    pub fn new(
        method: impl Into<String>,
        path: impl Into<String>,
        handler: HandlerMetadata,
    ) -> Result<Self, String> {
        crate::router::router_execution_context::RouterExecutionContext::validateMetadata(
            &handler,
        )?;
        let method = method.into().to_ascii_uppercase();
        super::super::router_explorer::validateMethod(&method)?;
        let path = path.into();
        let pattern = RoutePattern::compile(&path)?;
        let methodName = handler.methodName.clone();
        Ok(Self {
            method,
            rawPath: None,
            routeHook: None,
            path,
            host: None,
            hostList: None,
            controllerName: None,
            version: None,
            methodVersion: None,
            controllerVersion: None,
            instanceWrapper: None,
            controllerModule: None,
            methodName,
            graphEntrypoint: None,
            hostMatcher: handler.hostMatcher.clone(),
            handler: Arc::new(handler),
            filters: vec![],
            pattern,
            hostPattern: None,
        })
    }
}
