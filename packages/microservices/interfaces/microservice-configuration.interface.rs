use crate::TcpOptions;
pub enum MicroserviceOptions {
    Custom(std::sync::Arc<dyn nest_core::NativeTransport>),
    Tcp(TcpOptions),
    #[cfg(feature = "redis")]
    Redis(crate::RedisOptions),
    #[cfg(feature = "nats")]
    Nats(crate::NatsOptions),
    #[cfg(feature = "mqtt")]
    Mqtt(crate::MqttOptions),
    #[cfg(feature = "rmq")]
    Rmq(crate::RmqOptions),
    #[cfg(feature = "kafka")]
    Kafka(crate::KafkaOptions),
    #[cfg(feature = "grpc")]
    Grpc {
        routes: tonic::service::Routes,
        options: crate::GrpcOptions,
    },
}
