#[path = "identity.deserializer.rs"]
pub mod identity;
pub use identity::IdentityDeserializer;
#[path = "incoming-request.deserializer.rs"]
pub mod incoming_request;
#[path = "incoming-response.deserializer.rs"]
pub mod incoming_response;
#[path = "nats-request-json.deserializer.rs"]
mod nats_request;
pub use incoming_request::IncomingRequestDeserializer;
pub use incoming_response::IncomingResponseDeserializer;
pub use nats_request::NatsRequestJSONDeserializer;

#[path = "nats-response-json.deserializer.rs"]
pub mod nats_response;

pub use nats_response::NatsResponseJSONDeserializer;

#[cfg(feature = "kafka")]
#[path = "kafka-request.deserializer.rs"]
pub mod kafka_request;

#[cfg(feature = "kafka")]
pub use kafka_request::KafkaRequestDeserializer;

#[cfg(feature = "kafka")]
#[path = "kafka-response.deserializer.rs"]
pub mod kafka_response;

#[cfg(feature = "kafka")]
pub use kafka_response::KafkaResponseDeserializer;
