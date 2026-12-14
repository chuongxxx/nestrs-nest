#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServersChangedEvent {
    pub added: Vec<String>,
    pub deleted: Vec<String>,
}
#[derive(Debug, Clone)]
pub struct TransportEvent<K, T> {
    pub event: K,
    pub data: T,
}

#[path = "kafka.events.rs"]
pub mod kafka;

pub use kafka::*;

#[path = "mqtt.events.rs"]
pub mod mqtt;

pub use mqtt::*;

#[path = "nats.events.rs"]
pub mod nats;

pub use nats::*;

#[path = "redis.events.rs"]
pub mod redis;

pub use redis::*;

#[path = "rmq.events.rs"]
pub mod rmq;

pub use rmq::*;

#[path = "tcp.events.rs"]
pub mod tcp;

pub use tcp::*;

use nest_common::interfaces::TransportEventCallback;
use std::sync::{Arc, Mutex};
#[derive(Default)]
struct State {
    structured: Vec<(
        nest_common::interfaces::TransportEventKey,
        nest_common::interfaces::TransportPayloadCallback,
    )>,
    last: Option<&'static str>,
    listeners: Vec<(String, TransportEventCallback)>,
}
#[derive(Default, Clone)]
pub struct DriverEvents(Arc<Mutex<State>>);
impl DriverEvents {
    pub fn on(&self, event: &str, callback: TransportEventCallback) {
        let last = {
            let mut state = self.0.lock().unwrap();
            state.listeners.push((event.to_owned(), callback.clone()));
            state.last
        };
        if event == "status"
            && let Some(value) = last
        {
            Self::call(&callback, value)
        }
    }
    pub fn status(&self) -> Option<&'static str> {
        self.0.lock().unwrap().last
    }
    fn call(cb: &TransportEventCallback, value: &str) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(value)));
    }

    pub fn onPayload(
        &self,
        key: impl Into<nest_common::interfaces::TransportEventKey>,
        callback: nest_common::interfaces::TransportPayloadCallback,
    ) {
        self.0
            .lock()
            .unwrap()
            .structured
            .push((key.into(), callback));
    }
    pub fn emitPayload<T: Send + Sync + 'static>(
        &self,
        key: impl Into<nest_common::interfaces::TransportEventKey>,
        data: T,
    ) {
        let key = key.into();
        let callbacks: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .structured
            .iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, cb)| cb.clone())
            .collect();
        if callbacks.is_empty() {
            return;
        }
        let value = Arc::new(data) as nest_common::Instance;
        for cb in callbacks {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cb(value.clone())));
        }
    }
    pub fn emit(&self, event: &str, value: &str) {
        self.emitPayload(event, value.to_owned());
        self.emitText(event, value)
    }
    pub fn emitText(&self, event: &str, value: &str) {
        let listeners = self.0.lock().unwrap().listeners.clone();
        for (name, cb) in listeners {
            if name == event {
                Self::call(&cb, value)
            }
        }
    }
    pub fn transition(&self, status: &'static str, event: &str) {
        {
            let mut s = self.0.lock().unwrap();
            if s.last == Some(status) {
                return;
            }
            s.last = Some(status);
        }
        self.emit("status", status);
        if !event.is_empty() {
            self.emit(event, status)
        }
    }
    pub fn connected(&self) {
        self.transition("connected", "connect")
    }
    pub fn disconnected(&self) {
        self.transition("disconnected", "disconnect")
    }
    pub fn failure(&self, error: impl std::fmt::Display) {
        self.emit("error", &error.to_string());
        self.disconnected()
    }
}
