use super::RpcContext;
pub struct MqttContext<'a>(&'a RpcContext);
impl RpcContext {
    pub fn mqtt(&self) -> Option<MqttContext<'_>> {
        if self.transport != crate::Transport::MQTT {
            return None;
        }
        self.getArgByIndex::<String>(0)?;
        self.getArgByIndex::<rumqttc::v5::mqttbytes::v5::Publish>(1)?;
        Some(MqttContext(self))
    }
}
impl<'a> MqttContext<'a> {
    pub fn getTopic(&self) -> &'a String {
        self.0.getArgByIndex(0).unwrap()
    }
    pub fn getPacket(&self) -> &'a rumqttc::v5::mqttbytes::v5::Publish {
        self.0.getArgByIndex(1).unwrap()
    }
    pub fn getMetadata(&self) -> &'a crate::PacketMetadata {
        &self.0.metadata
    }
}
impl<'a> std::ops::Deref for MqttContext<'a> {
    type Target = RpcContext;
    fn deref(&self) -> &Self::Target {
        self.0
    }
}
