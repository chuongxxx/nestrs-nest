use super::RpcContext;
use crate::{KafkaConsumer, KafkaProducer};
use rdkafka::consumer::Consumer;
use rdkafka::message::OwnedMessage;
use std::sync::Arc;
pub type KafkaHeartbeat = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;
/// librdkafka performs network heartbeats on its own thread. Check the
/// assignment instead of sending a second protocol heartbeat from the app.
pub fn heartbeat(consumer: Arc<KafkaConsumer>, topic: String, partition: i32) -> KafkaHeartbeat {
    Arc::new(move || {
        let assigned = consumer.assignment().map_err(|e| e.to_string())?;
        if assigned.find_partition(&topic, partition).is_some() {
            Ok(())
        } else {
            Err("Kafka partition no longer assigned".into())
        }
    })
}
pub struct KafkaContext<'a>(&'a RpcContext);
impl RpcContext {
    pub fn kafka(&self) -> Option<KafkaContext<'_>> {
        if self.transport != crate::Transport::KAFKA {
            return None;
        }
        self.getArgByIndex::<OwnedMessage>(0)?;
        self.getArgByIndex::<i32>(1)?;
        self.getArgByIndex::<String>(2)?;
        self.getArgByIndex::<std::sync::Arc<KafkaConsumer>>(3)?;
        self.getArgByIndex::<KafkaHeartbeat>(4)?;
        self.getArgByIndex::<KafkaProducer>(5)?;
        self.getArgByIndex::<crate::PacketMetadata>(6)?;
        Some(KafkaContext(self))
    }
}
impl<'a> KafkaContext<'a> {
    pub fn getMessage(&self) -> &'a OwnedMessage {
        self.0.getArgByIndex(0).unwrap()
    }
    pub fn getPartition(&self) -> &'a i32 {
        self.0.getArgByIndex(1).unwrap()
    }
    pub fn getTopic(&self) -> &'a String {
        self.0.getArgByIndex(2).unwrap()
    }
    pub fn getConsumer(&self) -> &'a std::sync::Arc<KafkaConsumer> {
        self.0.getArgByIndex(3).unwrap()
    }
    /// librdkafka sends group heartbeats independently of the handler.
    pub fn getHeartbeat(&self) -> &'a KafkaHeartbeat {
        self.0.getArgByIndex(4).unwrap()
    }
    pub fn getProducer(&self) -> &'a KafkaProducer {
        self.0.getArgByIndex(5).unwrap()
    }
    pub fn getMetadata(&self) -> &'a crate::PacketMetadata {
        self.0.getArgByIndex(6).unwrap()
    }
}
impl<'a> std::ops::Deref for KafkaContext<'a> {
    type Target = RpcContext;
    fn deref(&self) -> &Self::Target {
        self.0
    }
}
