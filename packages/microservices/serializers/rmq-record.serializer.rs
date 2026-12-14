use crate::RmqRecordOptions;
pub struct RmqRecordSerializer;
impl RmqRecordSerializer {
    pub fn serialize<T: serde::Serialize + serde::de::DeserializeOwned>(
        packet: &T,
    ) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(packet)
    }
    pub fn request(
        pattern: serde_json::Value,
        record: crate::RmqRecord,
        id: Option<String>,
    ) -> serde_json::Result<(Vec<u8>, RmqRecordOptions)> {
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
        record: crate::RmqRecord,
    ) -> serde_json::Result<(Vec<u8>, RmqRecordOptions)> {
        Ok((
            Self::serialize(&crate::WritePacket::next(id, record.data))?,
            record.options,
        ))
    }
}
