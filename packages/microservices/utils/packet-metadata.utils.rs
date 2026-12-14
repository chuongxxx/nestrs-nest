use crate::PacketMetadata;
/// A repeated native header never represents a single text metadata value.
pub fn toPacketMetadata<'a>(
    entries: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
) -> PacketMetadata {
    let mut seen = std::collections::HashSet::new();
    let mut out = PacketMetadata::new();
    for (key, value) in entries {
        if !seen.insert(key) {
            out.remove(key);
        } else if let Some(value) = value {
            out.insert(key.to_owned(), value.to_owned());
        }
    }
    out
}
pub fn hasPacketMetadata(input: Option<&PacketMetadata>) -> bool {
    input.is_some_and(|m| !m.is_empty())
}
