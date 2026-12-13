pub fn getHostname(host: Option<&str>) -> Option<&str> {
    let host = host.filter(|value| !value.is_empty())?;
    let offset = if host.starts_with('[') {
        host.find(']').map_or(0, |pos| pos + 1)
    } else {
        0
    };
    Some(
        &host[..host[offset..]
            .find(':')
            .map_or(host.len(), |pos| pos + offset)],
    )
}
