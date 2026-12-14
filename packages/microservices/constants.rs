pub const TCP_DEFAULT_PORT: usize = 3000;
pub const TCP_DEFAULT_HOST: &str = "localhost";
pub const REDIS_DEFAULT_PORT: usize = 6379;
pub const REDIS_DEFAULT_HOST: &str = "localhost";
pub const NATS_DEFAULT_URL: &str = "nats://localhost:4222";
pub const MQTT_DEFAULT_URL: &str = "mqtt://localhost:1883";
pub const GRPC_DEFAULT_URL: &str = "localhost:5000";
pub const RMQ_DEFAULT_URL: &str = "amqp://localhost";
pub const KAFKA_DEFAULT_BROKER: &str = "localhost:9092";
pub const KAFKA_DEFAULT_CLIENT: &str = "nestjs-consumer";
pub const KAFKA_DEFAULT_GROUP: &str = "nestjs-group";
pub const MQTT_SEPARATOR: &str = "/";
pub const MQTT_WILDCARD_SINGLE: &str = "+";
pub const MQTT_WILDCARD_ALL: &str = "#";
pub const MQTT_MAX_TOPIC_LENGTH: usize = 65535;
pub const RMQ_DEFAULT_QUEUE: &str = "";
pub const RMQ_DEFAULT_PREFETCH_COUNT: usize = 0;
pub const RMQ_DEFAULT_IS_GLOBAL_PREFETCH_COUNT: bool = false;
pub const RMQ_DEFAULT_QUEUE_OPTIONS: &[(&str, &str)] = &[];
pub const RMQ_DEFAULT_NOACK: bool = true;
pub const RMQ_DEFAULT_PERSISTENT: bool = false;
pub const RMQ_DEFAULT_NO_ASSERT: bool = false;
pub const RMQ_DEFAULT_MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;
pub const RMQ_SEPARATOR: &str = ".";
pub const RMQ_WILDCARD_SINGLE: &str = "*";
pub const RMQ_WILDCARD_ALL: &str = "#";
pub const RMQ_MAX_SHORT_STRING_LENGTH: usize = 255;
pub const ECONNREFUSED: &str = "ECONNREFUSED";
pub const CONN_ERR: &str = "CONN_ERR";
pub const EADDRINUSE: &str = "EADDRINUSE";
pub const ENOTFOUND: &str = "ENOTFOUND";
pub const PATTERN_METADATA: &str = "microservices:pattern";
pub const PATTERN_EXTRAS_METADATA: &str = "microservices:pattern_extras";
pub const TRANSPORT_METADATA: &str = "microservices:transport";
pub const CLIENT_CONFIGURATION_METADATA: &str = "microservices:client";
pub const PATTERN_HANDLER_METADATA: &str = "microservices:handler_type";
pub const CLIENT_METADATA: &str = "microservices:is_client_instance";
pub const PARAM_ARGS_METADATA: &str = "__routeArguments__";
pub const REQUEST_PATTERN_METADATA: &str = "microservices:request_pattern";
pub const REPLY_PATTERN_METADATA: &str = "microservices:reply_pattern";
pub fn RMQ_NO_EVENT_HANDLER(pattern: &str) -> String {
    format!(
        "An unsupported event was received. It has been negative acknowledged, so it will not be re-delivered. Pattern: {pattern}"
    )
}
pub fn RMQ_NO_MESSAGE_HANDLER(pattern: &str) -> String {
    format!(
        "An unsupported message was received. It has been negative acknowledged, so it will not be re-delivered. Pattern: {pattern}"
    )
}
pub const GRPC_DEFAULT_PROTO_LOADER: &str = "@grpc/proto-loader";
pub fn NO_EVENT_HANDLER(pattern: &str) -> String {
    format!(
        "There is no matching event handler defined in the remote service. Event pattern: {pattern}"
    )
}
pub fn EVENT_HANDLER_REPLY_DEPRECATED(pattern: &str) -> String {
    format!(
        "DEPRECATED! An @EventPattern handler replied to a request sent with \"send()\". In the next major version, @EventPattern handlers will not reply to \"send()\": use @MessagePattern for handlers that reply, or send events with \"emit()\" instead. Pattern: {pattern}"
    )
}
pub const NO_MESSAGE_HANDLER: &str =
    "There is no matching message handler defined in the remote service.";
pub const DISCONNECTED_RMQ_MESSAGE: &str = "Disconnected from RMQ. Trying to reconnect.";
pub const CONNECTION_FAILED_MESSAGE: &str =
    "Connection to transport failed. Trying to reconnect...";
pub fn BLOCKED_RMQ_MESSAGE(reason: &str) -> String {
    format!("RMQ broker has blocked the connection (flow control). Reason: {reason}")
}
pub const UNBLOCKED_RMQ_MESSAGE: &str = "RMQ broker has unblocked the connection.";
pub const CONSUMER_CANCELLED_RMQ_MESSAGE: &str =
    "RMQ broker has cancelled the consumer. Trying to consume again.";
pub const DEFAULT_GRACE_PERIOD: usize = 10000;
pub const NATS_DEFAULT_GRACE_PERIOD: usize = DEFAULT_GRACE_PERIOD;
pub const MAX_TIMEOUT: usize = 2147483647;
pub const UNSERIALIZABLE_PATTERN: &str = "[UNSERIALIZABLE_PATTERN]";
