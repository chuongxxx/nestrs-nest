pub trait NatsCodec<T> {
    fn encode(&self, data: &T) -> serde_json::Result<Vec<u8>>;
    fn decode(&self, bytes: &[u8]) -> serde_json::Result<T>;
}
pub struct JsonCodec;
impl<T: serde::Serialize + serde::de::DeserializeOwned> NatsCodec<T> for JsonCodec {
    fn encode(&self, data: &T) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(data)
    }
    fn decode(&self, bytes: &[u8]) -> serde_json::Result<T> {
        serde_json::from_slice(bytes)
    }
}
