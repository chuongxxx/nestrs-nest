use crate::injector::instance_wrapper::{ContextId, HostComponentInfo, Instance};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub fn createContextId() -> ContextId {
    ContextId::new()
}
pub type ContextIdResolverFn = Arc<dyn Fn(&HostComponentInfo) -> ContextId + Send + Sync>;
pub struct ContextIdResolver {
    pub payload: Instance,
    pub resolve: ContextIdResolverFn,
}
pub enum Resolver {
    Function(ContextIdResolverFn),
    WithPayload(ContextIdResolver),
}

/// HTTP adapters supply their request extension and named nested extensions.
pub struct RequestContext {
    pub value: Instance,
    pub context_id: Option<ContextId>,
    pub nested_context_ids: HashMap<String, ContextId>,
}
pub trait ContextIdStrategy: Send + Sync {
    fn attach(&self, contextId: &ContextId, request: &RequestContext) -> Option<Resolver>;
}
static STRATEGY: RwLock<Option<Arc<dyn ContextIdStrategy>>> = RwLock::new(None);
pub struct ContextIdFactory;
impl ContextIdFactory {
    pub fn create() -> ContextId {
        createContextId()
    }
    pub fn getByRequest(request: Option<&RequestContext>, propsToInspect: &[&str]) -> ContextId {
        let Some(request) = request else {
            return Self::create();
        };
        if let Some(context) = &request.context_id {
            return context.clone();
        }
        for property in propsToInspect {
            if let Some(context) = request.nested_context_ids.get(*property) {
                return context.clone();
            }
        }
        let contextId = createContextId();
        let strategy = STRATEGY.read().unwrap().clone();
        if let Some(resolver) = strategy.and_then(|strategy| strategy.attach(&contextId, request)) {
            match resolver {
                Resolver::Function(resolve) => contextId.set_strategy_resolver(resolve),
                Resolver::WithPayload(resolver) => {
                    contextId.set_payload(Some(resolver.payload));
                    contextId.set_strategy_resolver(resolver.resolve);
                }
            }
        }
        contextId
    }
    pub fn getByRequestDefault(request: Option<&RequestContext>) -> ContextId {
        Self::getByRequest(request, &["raw"])
    }
    pub fn apply(strategy: Arc<dyn ContextIdStrategy>) {
        let previous = STRATEGY.write().unwrap().replace(strategy);
        drop(previous);
    }
    pub fn clear_strategy() {
        let previous = STRATEGY.write().unwrap().take();
        drop(previous);
    }
}
