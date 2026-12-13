use super::{
    interfaces::{
        edge_interface::*, enhancer_metadata_cache_entry_interface::*, entrypoint_interface::*,
        extras_interface::*, node_interface::*, serialized_graph_metadata_interface::*,
    },
    partial_graph_host::PartialGraphHost,
    serialized_graph::SerializedGraph,
};
use crate::injector::{
    container::NestContainer, instance_wrapper::InstanceWrapper, module::Module,
};
use std::sync::{Arc, Mutex};
pub struct GraphInspector {
    container: Arc<NestContainer>,
    graph: Arc<SerializedGraph>,
    enhancersMetadataCache: Mutex<Vec<EnhancerMetadataCacheEntry>>,
}
impl GraphInspector {
    pub fn new(container: Arc<NestContainer>) -> Self {
        Self {
            graph: container.serializedGraph(),
            container,
            enhancersMetadataCache: Mutex::new(vec![]),
        }
    }
    pub fn inspectModules(&self, modules: Option<Vec<Arc<Module>>>) {
        if let Err(error) = self.tryInspectModules(modules) {
            self.container.logger().log(error);
        }
    }
    pub fn tryInspectModules(&self, modules: Option<Vec<Arc<Module>>>) -> Result<(), String> {
        let _graph = self.container.tryGraphRead()?;
        // Build in an isolated graph and publish a coherent snapshot in one write.
        let _guard = self.graph.refresh.lock().unwrap();
        let next = Arc::new(SerializedGraph::new());
        let builder = Self {
            container: self.container.clone(),
            graph: next.clone(),
            enhancersMetadataCache: Mutex::new(vec![]),
        };
        let live = self.container.getModules().values();
        let previous = modules.as_ref().map(|_| self.graph.toJSON());
        let modules = match modules {
            None => live,
            Some(modules) => {
                // Upstream subset inspection adds/updates the requested modules;
                // it does not delete every module inspected previously. Rebuild
                // the live union to preserve a coherent snapshot and prune stale
                // identities and edges from removed modules.
                let previous = previous.as_ref().expect("subset snapshot");
                live.into_iter()
                    .filter(|module| {
                        previous.nodes.contains_key(module.id())
                            || modules.iter().any(|m| Arc::ptr_eq(m, module))
                    })
                    .collect()
            }
        };
        for m in &modules {
            builder.insertModuleNode(m);
            builder.insertClassNodes(m);
            builder.insertModuleToModuleEdges(m);
        }
        for m in &modules {
            for (_, w) in m
                .providers()
                .into_iter()
                .chain(m.controllers())
                .chain(m.injectables())
            {
                builder.inspectInstanceWrapper(&w, m);
            }
        }
        for module in &modules {
            builder.inspectDeclaredEnhancers(module);
        }
        for entry in self.enhancersMetadataCache.lock().unwrap().iter() {
            builder.insertEnhancerEdge(entry);
        }
        let mut snapshot = next.toJSON();
        if let Some(previous) = previous {
            snapshot.status = previous.status;
            snapshot.metadata = previous.metadata;
        }
        self.graph.publish(snapshot);
        Ok(())
    }
    pub fn registerPartial(&self, error: GraphCause) {
        self.graph
            .markPartial(SerializedGraphMetadata { cause: error });
        PartialGraphHost::register(self.graph.clone());
    }
    pub fn inspectInstanceWrapper(&self, source: &InstanceWrapper, moduleRef: &Module) {
        for (i, target) in source.getCtorMetadata().into_iter().enumerate() {
            if let Some(target) = target {
                self.insertClassToClassEdge(
                    source,
                    &target,
                    moduleRef,
                    Some(KeyOrIndex::Index(i)),
                    InjectionType::Constructor,
                );
            }
        }
        for p in source.getPropertiesMetadata() {
            self.insertClassToClassEdge(
                source,
                &p.wrapper,
                moduleRef,
                Some(p.symbol.map_or_else(|| KeyOrIndex::Key(p.key), KeyOrIndex::Symbol)),
                InjectionType::Property,
            );
        }
        // Decorator edges are emitted by insertEnhancerEdge with method metadata.
    }
    pub fn insertEnhancerMetadataCache(&self, entry: EnhancerMetadataCacheEntry) {
        self.enhancersMetadataCache.lock().unwrap().push(entry);
    }
    pub fn insertOrphanedEnhancer(&self, mut entry: OrphanedEnhancerDefinition) {
        if entry.r#ref.is_empty() {
            entry.r#ref = "Object".into();
        }
        self.graph.insertOrphanedEnhancer(entry);
    }
    pub fn insertAttachedEnhancer(&self, wrapper: &InstanceWrapper) {
        self.graph.insertAttachedEnhancer(wrapper.id());
    }
    pub fn insertEntrypointDefinition(&self, mut definition: Entrypoint, parentId: &str) {
        definition.id = Some(format!("{}_{}", definition.classNodeId, definition.methodName));
        self.graph.insertEntrypoint(definition, parentId);
    }
    pub fn insertClassNode(&self, moduleRef: &Module, wrapper: &InstanceWrapper, kind: &str) {
        self.graph.insertNode(Node {
            id: wrapper.id().into(),
            label: wrapper.name.clone(),
            parent: Some(moduleRef.id().into()),
            metadata: NodeMetadata::Class(Box::new(ClassNode {
                kind: kind.into(),
                sourceModuleName: moduleRef.name().into(),
                durable: wrapper.isDependencyTreeDurable(),
                is_static: wrapper.isDependencyTreeStatic(),
                transient: wrapper.isTransient(),
                exported: moduleRef.exports().contains(&wrapper.token),
                scope: wrapper.scope(),
                token: wrapper.token.clone(),
                subtype: wrapper.enhancer_subtype().map(|kind| {
                    match kind {
                        crate::constants::EnhancerSubtype::Guard => "guard",
                        crate::constants::EnhancerSubtype::Interceptor => "interceptor",
                        crate::constants::EnhancerSubtype::Pipe => "pipe",
                        crate::constants::EnhancerSubtype::Filter => "filter",
                    }
                    .to_owned()
                }),
                initTime: wrapper
                    .initTime()
                    .map(|time| time.as_millis().min(u64::MAX as u128) as u64),
                global: false,
                internal: &wrapper.token == moduleRef.metatype(),
                enhancers: vec![],
            })),
        });
    }
    fn insertModuleNode(&self, moduleRef: &Module) {
        self.graph.insertNode(Node {
            id: moduleRef.id().into(),
            label: moduleRef.name().into(),
            parent: None,
            metadata: NodeMetadata::Module(ModuleNode {
                global: moduleRef.isGlobal(),
                dynamic: self
                    .container
                    .getDynamicMetadataByToken(&moduleRef.token())
                    .is_some(),
                internal: moduleRef.name() == "InternalCoreModule",
            }),
        });
    }
    fn insertModuleToModuleEdges(&self, moduleRef: &Module) {
        for target in moduleRef.imports() {
            self.graph.insertEdge(Edge {
                id: String::new(),
                source: moduleRef.id().into(),
                target: target.id().into(),
                metadata: EdgeMetadata::ModuleToModule(ModuleToModuleEdgeMetadata {
                    common: CommonEdgeMetadata {
                        sourceModuleName: moduleRef.name().into(),
                        targetModuleName: target.name().into(),
                    },
                }),
            });
        }
    }
    fn inspectDeclaredEnhancers(&self, module: &Module) {
        use crate::{
            constants::EnhancerSubtype,
            injector::{instance_wrapper::Provider, module::HostCollection},
        };
        let Some(metadata) = self.container.metadata(&module.token()) else {
            return;
        };
        for provider in metadata.controllers.iter().chain(&metadata.providers) {
            let token = &provider.registration.token;
            let Some(host) = module
                .getWrapper(token, HostCollection::Controllers)
                .or_else(|| module.getProviderByKey(token))
            else {
                continue;
            };
            if host.isDetached() {
                continue;
            }
            if let Provider::Class {
                metatype: crate::injector::instance_wrapper::Metatype::Class { type_id, .. },
                ..
            } = &provider.registration.provider
                && host.class_ref() != Some(*type_id)
            {
                continue;
            }
            for reference in &provider.enhancer_references {
                let target = reference
                    .token
                    .as_ref()
                    .and_then(|token| module.getWrapper(token, HostCollection::Injectables));
                if reference.token.is_some()
                    && target.as_ref().is_none_or(|wrapper| wrapper.isDetached())
                {
                    continue;
                }
                let subtype = match reference.subtype {
                    EnhancerSubtype::Guard => "guard",
                    EnhancerSubtype::Pipe => "pipe",
                    EnhancerSubtype::Interceptor => "interceptor",
                    EnhancerSubtype::Filter => "filter",
                };
                self.insertEnhancerEdge(&EnhancerMetadataCacheEntry {
                    targetNodeId: Some(host.id().to_owned()),
                    moduleToken: module.token(),
                    classRef: token.clone(),
                    methodKey: reference.method.clone(),
                    enhancerRef: target.is_none().then(|| reference.name.clone()),
                    enhancerInstanceWrapper: target,
                    subtype: subtype.into(),
                });
            }
        }
    }
    fn insertEnhancerEdge(&self, entry: &EnhancerMetadataCacheEntry) {
        let Some(moduleRef) = self.container.getModuleByKey(&entry.moduleToken) else {
            return;
        };
        // A cached enhancer targets a specific wrapper identity when supplied;
        // never attach old metadata to a replacement with the same token.
        let Some((_, source)) = moduleRef
            .controllers()
            .into_iter()
            .chain(moduleRef.providers())
            .find(|(t, wrapper)| {
                t == &entry.classRef
                    && entry
                        .targetNodeId
                        .as_ref()
                        .is_none_or(|id| id == wrapper.id())
            })
        else {
            return;
        };
        if source.isDetached() {
            return;
        }
        if let Some(target) = &entry.enhancerInstanceWrapper {
            if target.isDetached() || self.graph.getNodeById(target.id()).is_none() {
                return;
            }
            self.insertClassToClassEdge(
                &source,
                target,
                &moduleRef,
                None,
                InjectionType::Decorator,
            );
        }
        self.graph.appendEnhancer(
            source.id(),
            EnhancerNode {
                id: entry
                    .enhancerInstanceWrapper
                    .as_ref()
                    .map(|w| w.id().into()),
                name: entry.enhancerRef.clone(),
                methodKey: entry.methodKey.clone(),
                subtype: entry.subtype.clone(),
            },
        );
    }
    fn insertClassToClassEdge(
        &self,
        source: &InstanceWrapper,
        target: &InstanceWrapper,
        moduleRef: &Module,
        keyOrIndex: Option<KeyOrIndex>,
        injectionType: InjectionType,
    ) {
        if source.isDetached() || target.isDetached() {
            return;
        }
        self.graph.insertEdge(Edge {
            id: String::new(),
            source: source.id().into(),
            target: target.id().into(),
            metadata: EdgeMetadata::ClassToClass(Box::new(ClassToClassEdgeMetadata {
                common: CommonEdgeMetadata {
                    sourceModuleName: moduleRef.name().into(),
                    targetModuleName: target.host_name().into(),
                },
                sourceClassName: source.name.clone(),
                targetClassName: target.name.clone(),
                sourceClassToken: source.token.clone(),
                targetClassToken: target.token.clone(),
                injectionType,
                keyOrIndex,
                internal: false,
            })),
        });
    }
    fn insertClassNodes(&self, moduleRef: &Module) {
        for (kind, collection) in [
            ("provider", moduleRef.providers()),
            ("injectable", moduleRef.injectables()),
            ("controller", moduleRef.controllers()),
        ] {
            for (_, w) in collection {
                if !w.isDetached() {
                    self.insertClassNode(moduleRef, &w, kind);
                }
            }
        }
    }
}
