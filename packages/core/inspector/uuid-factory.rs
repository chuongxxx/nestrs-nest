use super::deterministic_uuid_registry::DeterministicUuidRegistry;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UuidFactoryMode {
    Random,
    Deterministic,
}
static MODE: AtomicU8 = AtomicU8::new(0);
pub struct UuidFactory;
impl UuidFactory {
    pub fn set_mode(value: UuidFactoryMode) {
        MODE.store(
            if value == UuidFactoryMode::Random {
                0
            } else {
                1
            },
            Ordering::Release,
        );
    }
    pub fn get_default() -> String {
        Self::get("")
    }
    pub fn get(key: &str) -> String {
        if MODE.load(Ordering::Acquire) == 1 {
            DeterministicUuidRegistry::get(key, 0)
        } else {
            Self::random_id()
        }
    }
    pub(crate) fn random_id() -> String {
        nest_common::internal::randomStringGenerator()
    }
}
