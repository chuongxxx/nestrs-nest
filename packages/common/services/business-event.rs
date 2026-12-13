use super::{ConsoleLoggerOptions, Logger};
use serde_json::json;
use std::io::Write;
use std::sync::{Arc, LazyLock};

static LOGGER: LazyLock<Logger> = LazyLock::new(|| {
    Logger::withOptions(
        "Business",
        ConsoleLoggerOptions {
            json: true,
            writer: Some(Arc::new(|_, line| {
                // A closed diagnostic stream must not fail a committed operation.
                let _ = writeln!(std::io::stderr().lock(), "{line}");
            })),
            ..Default::default()
        },
    )
});

/// Emit after a successful state change. Use opaque IDs, never credentials or payloads.
pub struct BusinessEvent<'a> {
    pub action: &'static str,
    pub resource_id: &'a str,
    pub actor_id: Option<&'a str>,
}

impl BusinessEvent<'_> {
    pub fn record(&self) {
        LOGGER.log(json!({
            "event": self.action,
            "resource_id": self.resource_id,
            "actor_id": self.actor_id,
            "outcome": "success",
        }));
    }
}
