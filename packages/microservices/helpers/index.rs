#[path = "json-socket.rs"]
pub mod json_socket;
#[cfg(feature = "kafka")]
#[path = "kafka-parser.rs"]
pub mod kafka_parser;
pub use crate::utils::transform_pattern;
pub use json_socket::JsonSocketOptions;
pub use transform_pattern::transformPatternToRoute;

#[path = "tcp-socket.rs"]
pub mod tcp_socket;

#[cfg(feature = "grpc")]
#[path = "grpc-helpers.rs"]
pub mod grpc_helpers;

#[cfg(feature = "kafka")]
#[path = "kafka-logger.rs"]
pub mod kafka_logger;

#[cfg(feature = "kafka")]
#[path = "kafka-reply-partition-assigner.rs"]
pub mod kafka_reply_partition_assigner;

#[cfg(feature = "kafka")]
#[path = "kafka-group.rs"]
pub(crate) mod kafka_group;
#[cfg(feature = "kafka")]
#[path = "kafka-oauth.rs"]
pub mod kafka_oauth;

#[cfg(feature = "grpc")]
#[path = "grpc-dynamic.rs"]
pub mod grpc_dynamic;
