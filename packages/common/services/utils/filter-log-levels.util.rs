use crate::services::{LOG_LEVELS, LogLevel};
pub fn filterLogLevels(value: &str) -> Result<Vec<LogLevel>, String> {
    let value = value.replace(' ', "").to_ascii_lowercase();
    if let Some(rest) = value.strip_prefix('>') {
        let threshold: LogLevel = rest
            .strip_prefix('=')
            .unwrap_or(rest)
            .parse()
            .map_err(|_| format!("parse error (unknown log level): {value}"))?;
        let inclusive = rest.starts_with('=');
        return Ok(LOG_LEVELS
            .into_iter()
            .filter(|level| *level > threshold || (inclusive && *level == threshold))
            .collect());
    }
    if value.contains(',') {
        return Ok(value
            .split(',')
            .filter_map(|level| level.parse().ok())
            .collect());
    }
    Ok(value
        .parse()
        .map(|level| vec![level])
        .unwrap_or_else(|_| LOG_LEVELS.to_vec()))
}
