use crate::ClientTcpOptions;
use std::net::SocketAddr;
pub enum ClientOptions {
    TcpHost {
        host: String,
        port: u16,
        options: ClientTcpOptions,
    },
    Tcp {
        address: SocketAddr,
        options: ClientTcpOptions,
    },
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
}
