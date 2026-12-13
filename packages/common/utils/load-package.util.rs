use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::{Arc, OnceLock, RwLock},
};

type Package = Arc<dyn Any + Send + Sync>;
type Registry = RwLock<HashMap<(String, TypeId), Package>>;
fn registry() -> &'static Registry {
    static PACKAGES: OnceLock<Registry> = OnceLock::new();
    PACKAGES.get_or_init(Registry::default)
}

// Never run a loader, Clone or Drop under the registry lock. A loader may
// recursively resolve a dependency, including on a different executor thread.
fn lookup<T: Clone + Send + Sync + 'static>(name: &str) -> Option<T> {
    let package = registry()
        .read()
        .unwrap()
        .get(&(name.into(), TypeId::of::<T>()))
        .cloned()?;
    package.downcast_ref::<T>().cloned()
}
fn publish<T: Clone + Send + Sync + 'static>(name: &str, value: T) -> T {
    let candidate: Package = Arc::new(value);
    let package = registry()
        .write()
        .unwrap()
        .entry((name.into(), TypeId::of::<T>()))
        .or_insert_with(|| candidate.clone())
        .clone();
    package
        .downcast_ref::<T>()
        .expect("package indexed by TypeId")
        .clone()
}
fn missing(name: &str, context: &str) -> String {
    let message = MISSING_REQUIRED_DEPENDENCY(name, context);
    crate::Logger::new("PackageLoader").error(message.clone());
    crate::Logger::flush();
    message
}

pub fn MISSING_REQUIRED_DEPENDENCY(name: &str, reason: &str) -> String {
    format!("The \"{name}\" package is missing. Please, make sure to install it to use {reason}.")
}

// Keep only short-lived coordination gates. Weak entries do not retain
// failed factories or their results. Sync callers never block a Tokio task
// that is loading the same dependency asynchronously.
type Gate = (std::sync::Mutex<()>, tokio::sync::Mutex<()>);
fn gate<T: 'static>(name: &str) -> Arc<Gate> {
    type Gates = std::sync::Mutex<HashMap<(String, TypeId), std::sync::Weak<Gate>>>;
    static GATES: OnceLock<Gates> = OnceLock::new();
    let mut gates = GATES.get_or_init(Default::default).lock().unwrap();
    let key = (name.to_owned(), TypeId::of::<T>());
    if let Some(existing) = gates.get(&key).and_then(std::sync::Weak::upgrade) {
        return existing;
    }
    if gates.len() > 128 {
        gates.retain(|_, gate| gate.strong_count() > 0);
    }
    let slot = Arc::new(Gate::default());
    gates.insert(key, Arc::downgrade(&slot));
    slot
}
thread_local! { static SYNC_LOADING: std::cell::Cell<bool> = const {std::cell::Cell::new(false)}; }
tokio::task_local! { static ASYNC_LOADING: (); }

async fn resolve_async<T: Clone + Send + Sync + 'static>(
    name: &str,
    loader: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    if let Some(value) = lookup(name) {
        return Ok(value);
    }
    let slot = gate::<T>(name);
    // Nested loaders must never wait on their own dependency chain.
    let _guard = if ASYNC_LOADING.try_with(|_| ()).is_ok() || SYNC_LOADING.get() {
        None
    } else {
        Some(slot.1.lock().await)
    };
    if let Some(value) = lookup(name) {
        return Ok(value);
    }
    ASYNC_LOADING
        .scope((), loader)
        .await
        .map(|v| publish(name, v))
}

/// Link a native crate by name. No dynamic library or Node runtime is required.
pub fn registerPackage<T: Clone + Send + Sync + 'static>(name: &str, value: T) -> T {
    publish(name, value)
}

/// Mandatory dependencies at the executable boundary follow Nest's exit(1).
/// Embedded callers can keep handling the Result from loadPackage[Sync].
pub fn requirePackage<T>(result: Result<T, String>) -> T {
    result.unwrap_or_else(|_| {
        crate::Logger::flush();
        std::process::exit(1)
    })
}
pub fn loadRegisteredPackage<T: Clone + Send + Sync + 'static>(name: &str, context: &str) -> T {
    requirePackage(lookup(name).ok_or_else(|| missing(name, context)))
}

pub fn tryLoadPackageSync<T>(loader: impl FnOnce() -> Result<T, String>) -> Option<T> {
    loader().ok()
}
pub fn loadPackageSync<T: Clone + Send + Sync + 'static>(
    packageName: &str,
    context: &str,
    loader: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    if let Some(package) = lookup(packageName) {
        return Ok(package);
    }
    let slot = gate::<T>(packageName);
    let guard = if SYNC_LOADING.get() || ASYNC_LOADING.try_with(|_| ()).is_ok() {
        None
    } else {
        Some(slot.0.lock().unwrap_or_else(|e| e.into_inner()))
    };
    if let Some(package) = lookup(packageName) {
        return Ok(package);
    }
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            SYNC_LOADING.set(self.0);
        }
    }
    let reset = Reset(SYNC_LOADING.replace(true));
    let result = loader().map(|value| publish(packageName, value));
    drop(reset);
    drop(guard);
    result.map_err(|_| missing(packageName, context))
}
pub async fn loadPackage<T, F>(packageName: &str, context: &str, loader: F) -> Result<T, String>
where
    T: Clone + Send + Sync + 'static,
    F: Future<Output = Result<T, String>>,
{
    resolve_async(packageName, loader)
        .await
        .map_err(|_| missing(packageName, context))
}
pub fn loadPackageOnce<T>(cache: &OnceLock<T>, loader: impl FnOnce() -> T) -> &T {
    cache.get_or_init(loader)
}

/// Optional imports are silent and failures are retriable.
pub async fn tryLoadPackage<T: Clone + Send + Sync + 'static>(
    packageName: &str,
    loader: impl Future<Output = Result<T, String>>,
) -> Option<T> {
    resolve_async(packageName, loader).await.ok()
}

pub fn loadPackageCached<T: Clone + Send + Sync + 'static>(name: &str) -> Result<T, String> {
    lookup(name).ok_or_else(||format!("Package \"{name}\" has not been loaded yet. Ensure loadPackage(\"{name}\", ...) has been awaited before calling loadPackageCached."))
}
