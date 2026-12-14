#[path = "identity.serializer.rs"]
pub mod identity;
pub use identity::IdentitySerializer;
#[cfg(feature = "kafka")]
#[path = "kafka-request.serializer.rs"]
pub mod kafka_request_serializer;

#[cfg(feature = "mqtt")]
#[path = "mqtt-record.serializer.rs"]
pub mod mqtt;

#[cfg(feature = "mqtt")]
pub use mqtt::*;

#[cfg(feature = "rmq")]
#[path = "rmq-record.serializer.rs"]
pub mod rmq;

#[cfg(feature = "rmq")]
pub use rmq::*;

#[cfg(feature = "nats")]
#[path = "nats-record.serializer.rs"]
pub mod nats;

#[cfg(feature = "nats")]
pub use nats::*;
