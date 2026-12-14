use crate::{ReadPacket, interfaces::kafka_options::*};
use rdkafka::Message;
pub struct KafkaRequestDeserializer;
impl KafkaRequestDeserializer {
    pub fn deserialize(message: &impl Message) -> ReadPacket {
        let id = headerValue(message, REPLY_TOPIC)
            .filter(|topic| validateTopic(topic).is_ok())
            .and_then(|_| headerValue(message, CORRELATION_ID));
        ReadPacket {
            pattern: message.topic().into(),
            data: fromKafkaPayload(message.payload()),
            id: id.map(str::to_owned),
            metadata: messageMetadata(message),
        }
    }
}
