use super::{filterLogLevels, isLogLevel};
use crate::services::LogLevel;
pub const LOG_LEVEL_ENV_VAR: &str = "NEST_LOG_LEVEL";
pub fn getEnvLogLevels() -> Option<Result<Vec<LogLevel>, String>> {
    parseEnvLogLevels(&std::env::var(LOG_LEVEL_ENV_VAR).ok()?)
}

fn parseEnvLogLevels(raw: &str) -> Option<Result<Vec<LogLevel>, String>> {
    let value = raw.replace(' ', "").to_ascii_lowercase();
    if value.is_empty() {
        return None;
    }
    if !value.starts_with('>') && !value.split(',').all(isLogLevel) {
        return Some(Err(format!("parse error (unknown log level): {value}")));
    }
    Some(filterLogLevels(&value))
}

#[test]
fn env_threshold_list_and_invalid_level_are_distinct() {
    use LogLevel::*;
    assert_eq!(parseEnvLogLevels(" "), None);
    assert_eq!(
        parseEnvLogLevels(" >= WARN "),
        Some(Ok(vec![Warn, Error, Fatal]))
    );
    assert_eq!(parseEnvLogLevels("log,debug"), Some(Ok(vec![Log, Debug])));
    for invalid in ["warn,unknown", ">=warn,error", ">", "fatal,"] {
        assert!(parseEnvLogLevels(invalid).unwrap().is_err());
    }
    assert_eq!(
        getEnvLogLevels(),
        std::env::var(LOG_LEVEL_ENV_VAR)
            .ok()
            .and_then(|s| parseEnvLogLevels(&s))
    );
}
