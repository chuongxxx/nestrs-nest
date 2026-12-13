use super::instance_wrapper::Instance;
use super::module::Module;
use crate::inspector::uuid_factory::UuidFactory;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex, RwLock, Weak, mpsc};

#[derive(Default)]
struct Registry {
    history: Vec<Instance>,
    subscribers: HashMap<u64, mpsc::Sender<Instance>>,
    next_subscriber: u64,
}
/// Replay registry: subscription receives history before new events.
#[derive(Clone, Default)]
pub struct RpcTargetRegistry(Arc<Mutex<Registry>>);
/// Native subscription: drop removes the registration immediately.
/// Receiver methods are exposed by Deref (recv, try_recv, recv_timeout).
pub struct RpcTargetSubscription {
    receiver: mpsc::Receiver<Instance>,
    registry: Weak<Mutex<Registry>>,
    id: u64,
}
impl Deref for RpcTargetSubscription {
    type Target = mpsc::Receiver<Instance>;
    fn deref(&self) -> &Self::Target {
        &self.receiver
    }
}
impl RpcTargetSubscription {
    pub fn unsubscribe(self) {}
}
impl Drop for RpcTargetSubscription {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let removed = registry.lock().unwrap().subscribers.remove(&self.id);
            drop(removed);
        }
        // Queued values are dropped only after releasing the registry lock.
    }
}
impl RpcTargetRegistry {
    pub fn subscribe(&self) -> RpcTargetSubscription {
        let (tx, rx) = mpsc::channel();
        let mut registry = self.0.lock().unwrap();
        // Replay and registration share the publisher's lock, preventing gaps.
        for target in &registry.history {
            let _ = tx.send(target.clone());
        }
        let id = registry.next_subscriber;
        registry.next_subscriber = id.checked_add(1).expect("RPC subscriber id exhausted");
        registry.subscribers.insert(id, tx);
        RpcTargetSubscription {
            receiver: rx,
            registry: Arc::downgrade(&self.0),
            id,
        }
    }
    pub fn subscriber_count(&self) -> usize {
        self.0.lock().unwrap().subscribers.len()
    }
    fn publish(&self, target: Instance) {
        let mut registry = self.0.lock().unwrap();
        registry.history.push(target.clone());
        registry
            .subscribers
            .retain(|_, tx| tx.send(target.clone()).is_ok());
    }
}
#[derive(Default)]
struct OrderedModules {
    entries: Vec<(String, Arc<Module>)>,
    indices: HashMap<String, usize>,
}
pub struct ModulesContainer {
    pub(crate) graph_state: Arc<Mutex<super::container::GraphWriteState>>,
    modules: RwLock<OrderedModules>,
    applicationId: String,
    pub(super) internal_core: Arc<RwLock<Option<Arc<Module>>>>,
    rpcTargetRegistry: RpcTargetRegistry,
}
impl Default for ModulesContainer {
    fn default() -> Self {
        Self::new()
    }
}
impl ModulesContainer {
    pub fn new() -> Self {
        Self {
            graph_state: Arc::new(Mutex::new(Default::default())),
            modules: RwLock::new(OrderedModules::default()),
            applicationId: UuidFactory::random_id(),
            internal_core: Default::default(),
            rpcTargetRegistry: RpcTargetRegistry::default(),
        }
    }
    /// Use for a coherent traversal through official container operations.
    /// Managed registry and Module structural edits share this admission gate.
    pub fn tryGraphRead(&self) -> Result<super::container::GraphReadGuard, String> {
        super::container::GraphReadGuard::acquire(&self.graph_state)
    }
    /// Named registry property, independent of the ordered module entries.
    pub fn internalCoreModule(&self) -> Option<Arc<Module>> {
        self.internal_core.read().unwrap().clone()
    }
    pub fn applicationId(&self) -> &str {
        &self.applicationId
    }
    pub fn getById(&self, id: &str) -> Option<Arc<Module>> {
        self.modules
            .read()
            .unwrap()
            .entries
            .iter()
            .find(|(_, module)| module.id() == id)
            .map(|(_, module)| module.clone())
    }
    pub fn getRpcTargetRegistry(&self) -> RpcTargetRegistry {
        self.rpcTargetRegistry.clone()
    }
    pub fn addRpcTarget(&self, target: Instance) {
        self.rpcTargetRegistry.publish(target);
    }
    pub fn set(&self, token: impl Into<String>, module: Arc<Module>) -> Option<Arc<Module>> {
        self.trySet(token, module)
            .expect("module registry edit rejected")
    }
    pub fn trySet(
        &self,
        token: impl Into<String>,
        module: Arc<Module>,
    ) -> Result<Option<Arc<Module>>, String> {
        let _writer = super::container::GraphWriteLease::acquire(&self.graph_state)?;
        module.bind_graph(&self.graph_state)?;
        let token = token.into();
        let mut modules = self.modules.write().unwrap();
        if let Some(index) = modules.indices.get(&token).copied() {
            Ok(Some(std::mem::replace(
                &mut modules.entries[index].1,
                module,
            )))
        } else {
            let index = modules.entries.len();
            modules.indices.insert(token.clone(), index);
            modules.entries.push((token, module));
            Ok(None)
        }
    }
    /// Checked lookup; distinguish a busy graph from a missing module.
    pub fn tryGet(&self, token: &str) -> Result<Option<Arc<Module>>, String> {
        let _read = self.tryGraphRead()?;
        Ok(self.get(token))
    }
    pub fn tryGetById(&self, id: &str) -> Result<Option<Arc<Module>>, String> {
        let _read = self.tryGraphRead()?;
        Ok(self.getById(id))
    }
    pub fn tryValues(&self) -> Result<Vec<Arc<Module>>, String> {
        let _read = self.tryGraphRead()?;
        Ok(self.values())
    }
    /// Restore an ordered registry savepoint while the enclosing graph
    /// transaction owns exclusive structural admission.
    pub(crate) fn restore_entries(&self, entries: Vec<(String, Arc<Module>)>) {
        let indices = entries
            .iter()
            .enumerate()
            .map(|(i, (key, _))| (key.clone(), i))
            .collect();
        let old = std::mem::replace(
            &mut *self.modules.write().unwrap(),
            OrderedModules { entries, indices },
        );
        drop(old);
    }
    pub fn get(&self, token: &str) -> Option<Arc<Module>> {
        let modules = self.modules.read().unwrap();
        modules
            .indices
            .get(token)
            .map(|index| modules.entries[*index].1.clone())
    }
    pub fn has(&self, token: &str) -> bool {
        self.modules.read().unwrap().indices.contains_key(token)
    }
    /// Insertion-ordered snapshot. Iteration never holds a registry lock.
    pub fn keys(&self) -> Vec<String> {
        self.modules
            .read()
            .unwrap()
            .entries
            .iter()
            .map(|(key, _)| key.clone())
            .collect()
    }
    pub fn size(&self) -> usize {
        self.len()
    }
    pub fn forEach(&self, mut callback: impl FnMut(Arc<Module>, &str, &Self)) {
        for (key, module) in self.entries() {
            callback(module, &key, self);
        }
    }
    pub fn values(&self) -> Vec<Arc<Module>> {
        self.modules
            .read()
            .unwrap()
            .entries
            .iter()
            .map(|(_, m)| m.clone())
            .collect()
    }
    pub fn entries(&self) -> Vec<(String, Arc<Module>)> {
        self.modules.read().unwrap().entries.clone()
    }
    pub fn len(&self) -> usize {
        self.modules.read().unwrap().entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn delete(&self, token: &str) -> Option<Arc<Module>> {
        self.tryDelete(token)
            .expect("module registry edit rejected")
    }
    pub fn tryDelete(&self, token: &str) -> Result<Option<Arc<Module>>, String> {
        let _writer = super::container::GraphWriteLease::acquire(&self.graph_state)?;
        let mut modules = self.modules.write().unwrap();
        let Some(index) = modules.indices.remove(token) else {
            return Ok(None);
        };
        let (_, removed) = modules.entries.remove(index);
        let changes = modules
            .entries
            .iter()
            .enumerate()
            .skip(index)
            .map(|(i, (key, _))| (key.clone(), i))
            .collect::<Vec<_>>();
        for (key, i) in changes {
            modules.indices.insert(key, i);
        }
        Ok(Some(removed))
    }
    pub fn clear(&self) {
        self.tryClear().expect("module registry edit rejected");
    }
    pub fn tryClear(&self) -> Result<(), String> {
        let _writer = super::container::GraphWriteLease::acquire(&self.graph_state)?;
        let old = std::mem::take(&mut *self.modules.write().unwrap());
        drop(old);
        Ok(())
    }
    /// Coherent checked snapshot for callers which must distinguish a busy
    /// transaction from an empty registry. Legacy entries() is a raw snapshot.
    pub fn tryEntries(&self) -> Result<Vec<(String, Arc<Module>)>, String> {
        let _reader = self.tryGraphRead()?;
        Ok(self.entries())
    }
}

impl IntoIterator for &ModulesContainer {
    type Item = (String, Arc<Module>);
    type IntoIter = std::vec::IntoIter<Self::Item>;
    fn into_iter(self) -> Self::IntoIter {
        self.entries().into_iter()
    }
}
