pub struct NatsResponseJSONDeserializer;
impl NatsResponseJSONDeserializer {
    pub fn deserialize(bytes: &[u8]) -> serde_json::Result<crate::WritePacket> {
        crate::IncomingResponseDeserializer::fromBytes(bytes)
    }
}
