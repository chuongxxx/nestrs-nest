use super::router_execution_context::HandlerMetadata;
#[derive(Clone)]
pub struct RouteDefinition {
    pub path: Vec<String>,
    pub requestMethod: String,
    pub targetCallback: HandlerMetadata,
    pub methodName: String,
    pub version: Option<Vec<Option<String>>>,
    pub filters: Vec<super::interfaces::exceptions_filter_interface::ExceptionFilterMetadata>,
}
pub struct PathsExplorer;
impl PathsExplorer {
    /// Native method metadata is supplied by the controller registration (no JS prototype reflection).
    pub fn scanForPaths(&self, methods: &[RouteDefinition]) -> Vec<RouteDefinition> {
        methods
            .iter()
            .filter(|m| !m.path.is_empty())
            .map(|m| {
                let mut m = m.clone();
                m.path = m
                    .path
                    .iter()
                    .map(|p| {
                        if p.is_empty() || p.starts_with('/') || p.starts_with("{/") {
                            p.clone()
                        } else {
                            format!("/{p}")
                        }
                    })
                    .collect();
                m
            })
            .collect()
    }
    pub fn exploreMethodMetadata(
        &self,
        methods: &[RouteDefinition],
        methodName: &str,
    ) -> Option<RouteDefinition> {
        self.scanForPaths(methods)
            .into_iter()
            .find(|m| m.methodName == methodName)
    }
}

pub struct PrototypePathsExplorer<'a>(&'a crate::metadata_scanner::MetadataScanner);
impl PathsExplorer {
    pub fn new(scanner: &crate::metadata_scanner::MetadataScanner) -> PrototypePathsExplorer<'_> {
        PrototypePathsExplorer(scanner)
    }
}
impl PrototypePathsExplorer<'_> {
    /// Method names are cached by prototype. Always read current descriptors,
    /// so replacing a handler or its metadata does not reuse a stale callback.
    pub fn scanForPaths(
        &self,
        prototype: &std::sync::Arc<crate::metadata_scanner::Prototype>,
        methods: &[RouteDefinition],
    ) -> Vec<RouteDefinition> {
        let routes = PathsExplorer.scanForPaths(methods);
        self.0
            .getAllMethodNames(Some(prototype))
            .iter()
            .flat_map(|name| {
                routes
                    .iter()
                    .filter(move |r| &r.methodName == name)
                    .cloned()
            })
            .collect()
    }
    pub fn exploreMethodMetadata(
        &self,
        prototype: &std::sync::Arc<crate::metadata_scanner::Prototype>,
        methods: &[RouteDefinition],
        name: &str,
    ) -> Option<RouteDefinition> {
        if !self
            .0
            .getAllMethodNames(Some(prototype))
            .iter()
            .any(|n| n == name)
        {
            return None;
        }
        PathsExplorer.exploreMethodMetadata(methods, name)
    }
}
