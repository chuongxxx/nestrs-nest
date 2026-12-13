use std::{
    any::{Any, TypeId},
    sync::{Arc, OnceLock, RwLock},
};
type TypeNames = std::collections::HashMap<TypeId, &'static str>;
static TYPE_NAMES: OnceLock<RwLock<TypeNames>> = OnceLock::new();
pub type Instance = Arc<dyn Any + Send + Sync>;
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum InjectionToken {
    Type(TypeId),
    String(String),
    Symbol(u64),
}
impl InjectionToken {
    pub fn of<T: ?Sized + 'static>() -> Self {
        Self::reflected::<T>()
    }
    /// Remember the name before type erasure, including manual dependencies
    /// and explicit #[Inject(Type)] tokens without a registered provider.
    pub fn reflected<T: ?Sized + 'static>() -> Self {
        let id = TypeId::of::<T>();
        let names = TYPE_NAMES.get_or_init(Default::default);
        if !names.read().unwrap().contains_key(&id) {
            names.write().unwrap().insert(id, std::any::type_name::<T>());
        }
        Self::Type(id)
    }
    pub fn reflectedName(&self) -> Option<&'static str> {
        let Self::Type(id) = self else { return None };
        TYPE_NAMES.get()?.read().unwrap().get(id).copied()
    }
    pub fn named(name: impl Into<String>) -> Self {
        Self::String(name.into())
    }
}
impl From<&str> for InjectionToken {
    fn from(name: &str) -> Self {
        Self::named(name)
    }
}
impl From<String> for InjectionToken {
    fn from(name: String) -> Self {
        Self::named(name)
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Scope {
    #[default]
    DEFAULT,
    TRANSIENT,
    REQUEST,
}
pub type InjectionFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Instance, String>> + Send>>;
pub type ProviderFactory = Arc<dyn Fn(Vec<Option<Instance>>) -> InjectionFuture + Send + Sync>;
