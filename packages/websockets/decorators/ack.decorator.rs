use crate::WsException;
use serde_json::Value;
use std::sync::{Arc, Mutex};
type Callback = Box<dyn FnOnce(Value) -> Result<(), WsException> + Send>;
/// Manual and automatic replies compete for one event-local acknowledgement.
#[derive(Default, Clone)]
pub struct Ack(Arc<Mutex<Option<Callback>>>);
impl Ack {
    pub fn new(send: impl FnOnce(Value) -> Result<(), WsException> + Send + 'static) -> Self {
        Self(Arc::new(Mutex::new(Some(Box::new(send)))))
    }
    pub fn send(&self, value: Value) -> Result<(), WsException> {
        let send = self
            .0
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| WsException::new("Acknowledgement unavailable"))?;
        send(value)
    }
    pub fn available(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }
}
