pub use nest_macros::{Injectable, injectable};

/// Give a native provider a fresh display name while keeping the class token,
/// inject list, scope and constructor intact.
pub fn mixin(mut provider: crate::Provider) -> crate::Provider {
    provider.name = crate::internal::randomStringGenerator();
    provider
}
