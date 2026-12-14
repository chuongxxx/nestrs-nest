use crate::MockFactory;
use nest_core::injector::instance_wrapper::{InjectionToken, Instance};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};
type Slot = Arc<OnceLock<Option<Instance>>>;
/// Per compilation, so a token in another test never sees this mock.
#[derive(Default)]
pub struct TestingInjector {
    mocker: Option<MockFactory>,
    instances: Mutex<HashMap<InjectionToken, Slot>>,
}
impl TestingInjector {
    pub fn setMocker(&mut self, mocker: MockFactory) {
        self.mocker = Some(mocker);
        self.instances.get_mut().unwrap().clear();
    }
    pub fn mockWrapper(&self, token: &InjectionToken) -> Option<Instance> {
        let factory = self.mocker.as_ref()?;
        let slot = self
            .instances
            .lock()
            .unwrap()
            .entry(token.clone())
            .or_default()
            .clone();
        let value = slot.get_or_init(|| factory(token)).clone();
        if value.is_none() {
            let mut entries = self.instances.lock().unwrap();
            if entries
                .get(token)
                .is_some_and(|current| Arc::ptr_eq(current, &slot))
            {
                entries.remove(token);
            }
        }
        value
    }
    pub fn intoMocker(self) -> MockFactory {
        Arc::new(move |token| self.mockWrapper(token))
    }
}
