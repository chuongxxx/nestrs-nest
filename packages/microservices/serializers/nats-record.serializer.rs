pub struct NatsRecordSerializer;
impl NatsRecordSerializer {
    pub fn serialize<T: serde::Serialize + serde::de::DeserializeOwned>(
        packet: &T,
    ) -> serde_json::Result<Vec<u8>> {
        crate::external_nats::NatsCodec::encode(&crate::external_nats::JsonCodec, packet)
    }
    pub fn request(
        pattern: serde_json::Value,
        record: crate::NatsRecord,
        id: Option<String>,
    ) -> serde_json::Result<(Vec<u8>, crate::PacketMetadata)> {
        let packet = crate::ReadPacket {
            pattern,
            data: record.data,
            metadata: Default::default(),
            id,
        };
        Ok((Self::serialize(&packet)?, record.headers))
    }
    pub fn response(
        id: &str,
        record: crate::NatsRecord,
    ) -> serde_json::Result<(Vec<u8>, crate::PacketMetadata)> {
        Ok((
            Self::serialize(&crate::WritePacket::next(id, record.data))?,
            record.headers,
        ))
    }
}
