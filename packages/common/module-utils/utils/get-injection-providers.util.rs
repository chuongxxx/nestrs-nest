use crate::{InjectionToken, Provider, interfaces::modules::ProviderKind};
use std::collections::{HashMap, HashSet};
pub fn getInjectionProviders(providers: &[Provider], inject: &[InjectionToken]) -> Vec<Provider> {
    collect_providers(providers, inject.iter())
}

/// Optional dependencies still participate in provider discovery when present.
/// Rust's DependencySpec already distinguishes optional and required tokens.
pub fn getInjectionProvidersForDependencies(
    providers: &[Provider],
    inject: &[crate::interfaces::modules::DependencySpec],
) -> Vec<Provider> {
    collect_providers(providers, inject.iter().map(|dep| &dep.token))
}

fn collect_providers<'a>(
    providers: &'a [Provider],
    inject: impl Iterator<Item = &'a InjectionToken>,
) -> Vec<Provider> {
    let mut lookup = HashMap::<InjectionToken, Vec<usize>>::new();
    for (index, provider) in providers.iter().enumerate() {
        lookup
            .entry(provider.token.clone())
            .or_default()
            .push(index);
    }
    let mut pending: HashSet<_> = inject.collect();
    let mut result = Vec::new();
    // Nest filters the provider list once per dependency level. Preserve
    // declaration order and distinct bindings that share the same token.
    while !pending.is_empty() {
        let mut indices = Vec::new();
        for token in pending.drain() {
            if let Some(matches) = lookup.remove(token) {
                indices.extend(matches);
            }
        }
        indices.sort_unstable();
        for index in indices {
            let provider = &providers[index];
            result.push(provider.clone());
            match &provider.kind {
                ProviderKind::Factory { inject, .. } => {
                    pending.extend(inject.iter().map(|dependency| &dependency.token))
                }
                ProviderKind::Existing(target) => {
                    pending.insert(target);
                }
                ProviderKind::Value(_) => {}
            }
        }
    }
    result
}
