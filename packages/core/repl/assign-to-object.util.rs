use std::collections::BTreeMap;
/// Native scope descriptors retain their enum payload and Arc-backed values.
pub fn assignToObject<'a, K: Ord + Clone, V: Clone>(
    target: &'a mut BTreeMap<K, V>,
    source: &BTreeMap<K, V>,
) -> &'a mut BTreeMap<K, V> {
    target.extend(source.iter().map(|(k, v)| (k.clone(), v.clone())));
    target
}
