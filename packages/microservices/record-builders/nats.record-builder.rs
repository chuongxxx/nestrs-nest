#[derive(Clone)]
pub struct NatsRecord<T = serde_json::Value> {
    pub data: T,
    pub headers: crate::PacketMetadata,
}
pub struct NatsRecordBuilder<T = serde_json::Value>(NatsRecord<T>);
impl<T> NatsRecordBuilder<T> {
    pub fn new(data: T) -> Self {
        Self(NatsRecord {
            data,
            headers: Default::default(),
        })
    }
    pub fn setData(mut self, data: T) -> Self {
        self.0.data = data;
        self
    }
    pub fn setHeaders(mut self, value: crate::PacketMetadata) -> Self {
        self.0.headers = value;
        self
    }

    pub fn build(self) -> NatsRecord<T> {
        self.0
    }
}
