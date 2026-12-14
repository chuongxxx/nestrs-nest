pub use crate::external_mqtt::{PublishProperties, QoS};
#[derive(Default, Clone)]
pub struct MqttRecordOptions {
    pub qos: Option<QoS>,
    pub retain: bool,
    pub dup: bool,
    pub properties: PublishProperties,
}
#[derive(Clone)]
pub struct MqttRecord<T = serde_json::Value> {
    pub data: T,
    pub options: MqttRecordOptions,
}
pub struct MqttRecordBuilder<T = serde_json::Value>(MqttRecord<T>);
impl<T> MqttRecordBuilder<T> {
    pub fn new(data: T) -> Self {
        Self(MqttRecord {
            data,
            options: Default::default(),
        })
    }
    pub fn setData(mut self, data: T) -> Self {
        self.0.data = data;
        self
    }
    pub fn setOptions(mut self, value: MqttRecordOptions) -> Self {
        self.0.options = value;
        self
    }
    pub fn setQoS(mut self, qos: QoS) -> Self {
        self.0.options.qos = Some(qos);
        self
    }
    pub fn setRetain(mut self, retain: bool) -> Self {
        self.0.options.retain = retain;
        self
    }
    pub fn setDup(mut self, dup: bool) -> Self {
        self.0.options.dup = dup;
        self
    }
    pub fn setProperties(mut self, properties: PublishProperties) -> Self {
        self.0.options.properties = properties;
        self
    }
    pub fn build(self) -> MqttRecord<T> {
        self.0
    }
}
