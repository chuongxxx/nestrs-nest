use crate::{WritePacket, interfaces::kafka_options::*};
use rdkafka::Message;
pub struct KafkaResponseDeserializer;
impl KafkaResponseDeserializer {
    pub fn deserialize(message: &impl Message) -> Option<WritePacket> {
        let id = headerValue(message, CORRELATION_ID)?;
        if let Some(error) = headerValue(message, NEST_ERR) {
            return Some(WritePacket::error(
                id,
                serde_json::from_str(error).unwrap_or_else(|_| error.into()),
            ));
        }
        let done = headerValue(message, NEST_IS_DISPOSED).is_some();
        if done && headerValue(message, NEST_NO_RESPONSE).is_some() {
            return Some(WritePacket::complete(id));
        }
        let mut packet = WritePacket::next(id, fromKafkaPayload(message.payload()));
        packet.isDisposed = done;
        Some(packet)
    }
}
