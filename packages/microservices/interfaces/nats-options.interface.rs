use crate::nats_driver::{ConnectOptions, HeaderMap, HeaderName, HeaderValue, ServerAddr};
use crate::{PacketMetadata, RpcException};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct NatsOptions {
    pub servers: Vec<ServerAddr>,
    pub queue: Option<String>,
    pub timeout: Duration,
    pub maxInFlight: usize,
    pub maxPayloadBytes: usize,
}
impl Default for NatsOptions {
    fn default() -> Self {
        Self {
            servers: vec![
                "nats://127.0.0.1:4222"
                    .parse()
                    .expect("valid loopback NATS URL"),
            ],
            queue: None,
            timeout: Duration::from_secs(5),
            maxInFlight: 128,
            maxPayloadBytes: 1024 * 1024,
        }
    }
}
impl NatsOptions {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.servers.is_empty()
            || self.timeout.is_zero()
            || self.maxInFlight == 0
            || self.maxInFlight > tokio::sync::Semaphore::MAX_PERMITS
            || self.maxPayloadBytes == 0
        {
            return Err("invalid NATS transport options".into());
        }
        Ok(())
    }
    pub(crate) async fn connect(
        &self,
        events: crate::events::DriverEvents,
    ) -> Result<crate::nats_driver::Client, String> {
        let options = ConnectOptions::new();
        let options = {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let update_events = events.clone();
            tokio::spawn(async move {
                while let Some(update) = receiver.recv().await {
                    emit_update(&update_events, update);
                }
            });
            options.topology_callback(move |before, after| {
                let mut previous = before.iter().cloned().collect();
                if let Some(update) = changed_servers(&mut previous, after.to_vec()) {
                    let _ = sender.send(update);
                }
            })
        };
        options
            .event_callback(move |event| {
                let events = events.clone();
                async move {
                    use crate::nats_driver::Event;
                    match event {
                        Event::Connected => {
                            let reconnect = events.status() == Some("reconnecting");
                            events.connected();
                            if reconnect {
                                events.emit("reconnect", "connected")
                            }
                        }
                        Event::Disconnected => {
                            events.disconnected();
                            events.transition("reconnecting", "")
                        }
                        Event::Closed => events.disconnected(),
                        Event::ClientError(err) => events.emit("error", &err.to_string()),
                        Event::ServerError(err) => events.emit("error", &err.to_string()),
                        Event::SlowConsumer(id) => events.emit("warning", &id.to_string()),
                        _ => {}
                    }
                }
            })
            .connect(self.servers.clone())
            .await
            .map_err(|error| error.to_string())
    }
}

pub(crate) fn headers(metadata: PacketMetadata) -> Result<HeaderMap, RpcException> {
    let mut headers = HeaderMap::new();
    for (key, value) in metadata {
        let key: HeaderName = key
            .parse()
            .map_err(|_| RpcException::new("invalid NATS header name"))?;
        let value: HeaderValue = value
            .parse()
            .map_err(|_| RpcException::new("invalid NATS header value"))?;
        headers.insert(key, value);
    }
    Ok(headers)
}

fn changed_servers(
    previous: &mut std::collections::BTreeSet<String>,
    urls: Vec<String>,
) -> Option<crate::events::ServersChangedEvent> {
    let next = urls.into_iter().collect::<std::collections::BTreeSet<_>>();
    if next == *previous {
        return None;
    }
    let diff = crate::events::ServersChangedEvent {
        added: next.difference(previous).cloned().collect(),
        deleted: previous.difference(&next).cloned().collect(),
    };
    *previous = next;
    Some(diff)
}
fn emit_update(events: &crate::events::DriverEvents, update: crate::events::ServersChangedEvent) {
    let value = serde_json::json!({"added":update.added,"deleted":update.deleted}).to_string();
    events.emitPayload("update", update);
    events.emitText("update", &value);
}

#[test]
fn server_updates_are_set_differences() {
    let mut previous = ["a".into(), "b".into()].into_iter().collect();
    assert_eq!(
        changed_servers(&mut previous, vec!["b".into(), "a".into()]),
        None
    );
    let event = changed_servers(&mut previous, vec!["b".into(), "c".into(), "c".into()]).unwrap();
    assert_eq!(event.added, ["c"]);
    assert_eq!(event.deleted, ["a"]);
}
