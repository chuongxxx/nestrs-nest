use std::collections::HashSet;

/// None in the version list represents VERSION_NEUTRAL.
pub fn Version(mut versions: Vec<Option<String>>) -> Vec<Option<String>> {
    let mut seen = HashSet::new();
    versions.retain(|version| seen.insert(version.clone()));
    versions
}
