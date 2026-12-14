use crate::{PacketMetadata, RpcException};
use rumqttc::{
    Transport,
    v5::{
        AsyncClient, Event, EventLoop, Incoming, MqttOptions as ConnectionOptions,
        mqttbytes::{
            QoS,
            v5::{Filter, PublishProperties, SubscribeReasonCode},
        },
    },
};
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone)]
pub struct MqttOptions {
    pub host: String,
    pub port: u16,
    pub transport: Transport,
    pub credentials: Option<(String, String)>,
    pub qos: QoS,
    pub timeout: Duration,
    pub maxInFlight: usize,
    pub maxPayloadBytes: usize,
}
impl Default for MqttOptions {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 1883,
            transport: Transport::tcp(),
            credentials: None,
            qos: QoS::AtLeastOnce,
            timeout: Duration::from_secs(5),
            maxInFlight: 128,
            maxPayloadBytes: 1024 * 1024,
        }
    }
}
impl MqttOptions {
    pub(crate) fn validate(&self) -> Result<(), RpcException> {
        if self.host.is_empty()
            || self.port == 0
            || self.timeout.is_zero()
            || self.maxInFlight == 0
            || self.maxInFlight > tokio::sync::Semaphore::MAX_PERMITS
            || self.maxPayloadBytes == 0
        {
            return Err(RpcException::new("invalid MQTT transport options"));
        }
        Ok(())
    }
    pub(crate) fn session(&self) -> (AsyncClient, EventLoop) {
        let id = format!("nest-{}", &Uuid::new_v4().simple().to_string()[..18]);
        let mut options = ConnectionOptions::new(id, self.host.clone(), self.port);
        options.set_transport(self.transport.clone());
        if let Some((username, password)) = &self.credentials {
            options.set_credentials(username.clone(), password.clone());
        }
        AsyncClient::new(options, 32)
    }
}

pub(crate) async fn ready(
    driver: &mut EventLoop,
    events: &crate::events::DriverEvents,
) -> Result<(), RpcException> {
    loop {
        if let Event::Incoming(Incoming::ConnAck(ack)) = driver.poll().await.map_err(mqttError)? {
            events.transition("connected", "");
            events.emitPayload("connect", ack);
            events.emitText("connect", "connected");
            return Ok(());
        }
    }
}
pub(crate) async fn subscribe(
    client: &AsyncClient,
    driver: &mut EventLoop,
    filters: Vec<String>,
    qos: QoS,
) -> Result<(), RpcException> {
    if filters.is_empty() {
        return Ok(());
    }
    client
        .subscribe_many(filters.into_iter().map(|filter| Filter::new(filter, qos)))
        .await
        .map_err(mqttError)?;
    loop {
        if let Event::Incoming(Incoming::SubAck(ack)) = driver.poll().await.map_err(mqttError)? {
            if ack
                .return_codes
                .iter()
                .any(|code| !matches!(code, SubscribeReasonCode::Success(_)))
            {
                return Err(RpcException::new(
                    "MQTT broker did not grant a requested subscription",
                ));
            }
            return Ok(());
        }
    }
}

pub(crate) fn publishProperties(metadata: PacketMetadata) -> PublishProperties {
    PublishProperties {
        user_properties: metadata.into_iter().collect(),
        ..Default::default()
    }
}
pub(crate) fn replyTopic(topic: &str) -> String {
    format!("{topic}/reply")
}
pub(crate) fn mqttError(error: impl std::fmt::Display) -> RpcException {
    RpcException::new(error.to_string())
}
