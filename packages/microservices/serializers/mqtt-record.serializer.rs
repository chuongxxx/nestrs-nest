use crate::MqttRecordOptions;
pub struct MqttRecordSerializer;
impl MqttRecordSerializer {
    pub fn serialize<T: serde::Serialize + serde::de::DeserializeOwned>(
        packet: &T,
    ) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(packet)
    }
    pub fn request(
        pattern: serde_json::Value,
        record: crate::MqttRecord,
        id: Option<String>,
    ) -> serde_json::Result<(Vec<u8>, MqttRecordOptions)> {
        let packet = crate::ReadPacket {
            pattern,
            data: record.data,
            metadata: Default::default(),
            id,
        };
        Ok((Self::serialize(&packet)?, record.options))
    }
    pub fn response(
        id: &str,
        record: crate::MqttRecord,
    ) -> serde_json::Result<(Vec<u8>, MqttRecordOptions)> {
        Ok((
            Self::serialize(&crate::WritePacket::next(id, record.data))?,
            record.options,
        ))
    }
}
