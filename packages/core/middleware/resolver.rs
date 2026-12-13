use super::{
    builder::{Middleware, MiddlewareConfiguration, MiddlewareEntry},
    utils::{isMiddlewareRouteExcludedForRoutes, matchesRequestedVersion},
};
use crate::{
    adapters::HttpRequest, application_config::VersioningOptions,
    injector::instance_wrapper::ContextId,
};
pub struct MiddlewareResolver;
pub struct ApplicationMiddlewareResolver<'a> {
    registry: &'a super::container::MiddlewareContainer,
    injector: &'a crate::injector::injector::Injector,
}
impl MiddlewareResolver {
    pub fn new<'a>(
        registry: &'a super::container::MiddlewareContainer,
        injector: &'a crate::injector::injector::Injector,
    ) -> ApplicationMiddlewareResolver<'a> {
        ApplicationMiddlewareResolver { registry, injector }
    }
}
impl ApplicationMiddlewareResolver<'_> {
    pub async fn resolveInstances(
        &self,
        module: &std::sync::Arc<crate::injector::module::Module>,
        key: &str,
    ) -> Result<(), String> {
        let configs = self
            .registry
            .getMiddlewareConfigurations(key)
            .unwrap_or_default();
        self.prepareModule(key, module, &configs).await
    }
    /// Each module can start DI as soon as its own configure hook finishes.
    pub(crate) async fn prepareModule(
        &self,
        key: &str,
        host: &std::sync::Arc<crate::injector::module::Module>,
        entries: &[MiddlewareConfiguration],
    ) -> Result<(), String> {
        if self
            .registry
            .module(key)
            .is_some_and(|m| !std::sync::Arc::ptr_eq(&m, host))
        {
            return Err(format!("middleware belongs to another application: {key}"));
        }
        let mut seen = std::collections::HashSet::new();
        let mut pending = Vec::new();
        for entry in entries.iter().flat_map(|config| &config.middleware) {
            if let MiddlewareEntry::Provider {
                wrapper: Some(wrapper),
                ..
            } = entry.unbound()
            {
                if seen.insert(wrapper.id()) {
                    pending.push(self.injector.loadMiddleware(wrapper, host));
                }
            }
        }
        futures_util::future::try_join_all(pending).await?;
        Ok(())
    }
}
impl MiddlewareResolver {
    pub fn resolveInstances(
        &self,
        config: &[MiddlewareConfiguration],
        request: &HttpRequest,
    ) -> Result<Vec<Middleware>, String> {
        self.resolveInstancesInContext(config, request, None, None)
    }
    pub fn resolveInstancesInContext(
        &self,
        config: &[MiddlewareConfiguration],
        request: &HttpRequest,
        context: Option<&ContextId>,
        versioning: Option<&VersioningOptions>,
    ) -> Result<Vec<Middleware>, String> {
        self.resolveForRoutes(config, request, context, versioning, &[])
    }
    pub(crate) fn resolveForRoutes(
        &self,
        config: &[MiddlewareConfiguration],
        request: &HttpRequest,
        context: Option<&ContextId>,
        versioning: Option<&VersioningOptions>,
        served: &[crate::router::interfaces::resolved_route_interface::ResolvedRoute],
    ) -> Result<Vec<Middleware>, String> {
        let mut result = vec![];
        for entry in config {
            if isMiddlewareRouteExcludedForRoutes(&entry.exclude, request, versioning, served) {
                continue;
            }
            // Local to one request and configuration. Unlike a global request
            // table this needs no lock or cleanup when a future is cancelled.
            let mut handled = std::collections::HashSet::new();
            for route in &entry.forRoutes {
                if route.matchesMount(request)?
                    && matchesRequestedVersion(
                        request,
                        versioning,
                        &route.routeInfo().version,
                        true,
                    )
                {
                    let info = route
                        .logical
                        .as_deref()
                        .unwrap_or_else(|| route.routeInfo());
                    let key = (info.method.as_deref(), info.path.as_str());
                    if !handled.insert(key) {
                        continue;
                    }

                    // Only use()-style mounts consume the prefix. Route handlers and
                    // the continuation always retain the original request.
                    let mounted =
                        if route.routeInfo().method.is_none() && route.routeInfo().path != "/" {
                            route.mountView(request)?.map(std::sync::Arc::new)
                        } else {
                            None
                        };
                    for middleware in &entry.middleware {
                        let callback = self.resolveMiddlewareInstance(middleware, context)?;
                        if let Some(view) = mounted.clone() {
                            let bound: Middleware = std::sync::Arc::new(move |req, res, next| {
                                let (callback, view) = (callback.clone(), view.clone());
                                Box::pin(HttpRequest::scopeMount(
                                    Some((req.clone(), view)),
                                    async move { callback(req, res, next).await },
                                ))
                            });
                            result.push(bound);
                        } else {
                            result.push(callback);
                        }
                    }
                }
            }
        }
        Ok(result)
    }
    fn resolveMiddlewareInstance(
        &self,
        middleware: &MiddlewareEntry,
        context: Option<&ContextId>,
    ) -> Result<Middleware, String> {
        let mut middleware = middleware;
        loop {
            match middleware {
                MiddlewareEntry::Bound { inner, .. } => middleware = inner.as_ref(),
                MiddlewareEntry::Callback(callback) => return Ok(callback.clone()),
                MiddlewareEntry::Class(factory) | MiddlewareEntry::Provider { factory, .. } => {
                    return Ok(factory(
                        context.ok_or("DI middleware requires request context")?,
                    ));
                }
            }
        }
    }
}
