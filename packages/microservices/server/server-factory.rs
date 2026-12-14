use crate::{Server, ServerTCP};
use nest_core::NativeTransport;
use std::sync::Arc;

pub use crate::interfaces::microservice_configuration::MicroserviceOptions;
pub struct ServerFactory;
impl ServerFactory {
    pub fn create(registry: Arc<Server>, options: MicroserviceOptions) -> Arc<dyn NativeTransport> {
        match options {
            MicroserviceOptions::Custom(strategy) => strategy,
            MicroserviceOptions::Tcp(options) => Arc::new(ServerTCP::withServer(options, registry)),
            #[cfg(feature = "redis")]
            MicroserviceOptions::Redis(options) => {
                Arc::new(crate::ServerRedis::new(registry, options))
            }
            #[cfg(feature = "nats")]
            MicroserviceOptions::Nats(options) => {
                Arc::new(crate::ServerNats::new(registry, options))
            }
            #[cfg(feature = "mqtt")]
            MicroserviceOptions::Mqtt(options) => {
                Arc::new(crate::ServerMqtt::new(registry, options))
            }
            #[cfg(feature = "rmq")]
            MicroserviceOptions::Rmq(options) => Arc::new(crate::ServerRMQ::new(registry, options)),
            #[cfg(feature = "kafka")]
            MicroserviceOptions::Kafka(options) => {
                Arc::new(crate::ServerKafka::new(registry, options))
            }
            #[cfg(feature = "grpc")]
            MicroserviceOptions::Grpc { routes, options } => {
                Arc::new(crate::ServerGrpc::new(routes, options))
            }
        }
    }
}
