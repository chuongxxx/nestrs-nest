#![forbid(unsafe_code)]
#![allow(non_snake_case)]
#[path = "factories/rpc-params-factory.rs"]
pub mod params_factory;
pub use client::client_proxy_factory::{ClientOptions, ClientProxyFactory};
pub use nest_core::{NativeMicroservice as NestMicroservice, NativeTransport};
pub use server::server_factory::{MicroserviceOptions, ServerFactory};
#[cfg(feature = "grpc")]
pub use {
    client::client_grpc::ClientGrpc, interfaces::grpc_options::GrpcOptions,
    server::server_grpc::ServerGrpc,
};
#[cfg(feature = "kafka")]
pub use {
    client::client_kafka::ClientKafka, interfaces::kafka_options::KafkaOptions,
    server::server_kafka::ServerKafka,
};
#[cfg(feature = "mqtt")]
pub use {
    client::client_mqtt::ClientMqtt, interfaces::mqtt_options::MqttOptions,
    server::server_mqtt::ServerMqtt,
};
#[cfg(feature = "nats")]
pub use {
    client::client_nats::ClientNats, interfaces::nats_options::NatsOptions,
    server::server_nats::ServerNats,
};
#[cfg(feature = "rmq")]
pub use {
    client::client_rmq::ClientRMQ, interfaces::rmq_options::RmqOptions,
    server::server_rmq::ServerRMQ,
};
#[path = "client/index.rs"]
pub mod client;
#[cfg(feature = "kafka")]
#[path = "serializers/kafka-request.serializer.rs"]
pub mod kafka_request_serializer;
#[cfg(feature = "kafka")]
pub use helpers::kafka_parser::KafkaParser;
#[cfg(feature = "kafka")]
pub use kafka_request_serializer::KafkaRequestSerializer;
#[path = "deserializers/incoming-request.deserializer.rs"]
pub mod incoming_request;
#[path = "deserializers/incoming-response.deserializer.rs"]
pub mod incoming_response;
pub use incoming_request::IncomingRequestDeserializer;
pub use incoming_response::IncomingResponseDeserializer;
#[path = "ctx-host/index.rs"]
pub mod ctx_host;
#[path = "context/request-context-host.rs"]
pub mod request_context_host;
#[path = "context/rpc-context-creator.rs"]
pub mod rpc_context_creator;
pub use request_context_host::RequestContextHost;
pub use rpc_context_creator::RpcContextCreator;
#[path = "enums/index.rs"]
pub mod enums;
#[path = "exceptions/index.rs"]
pub mod exceptions;
#[path = "helpers/index.rs"]
pub mod helpers;
#[path = "interfaces/index.rs"]
pub mod interfaces;
#[path = "server/index.rs"]
pub mod server;
pub use client::{ClientProxy, ClientTCP, ClientTcpOptions, ResponseStream};
pub use ctx_host::{RpcContext, TcpContext};
pub use enums::Transport;
pub use exceptions::RpcException;
#[path = "utils/index.rs"]
pub mod utils;
pub use helpers::JsonSocketOptions;
pub use interfaces::{
    IncomingRequest, IncomingResponse, OutgoingEvent, OutgoingRequest, OutgoingResponse,
    PacketMetadata, ReadPacket, WritePacket,
};
pub use server::{MessageHandler, RpcResult, RpcStream, Server, ServerTCP, TcpOptions};
pub use utils::*;
#[cfg(feature = "redis")]
pub use {
    client::client_redis::ClientRedis, interfaces::redis_options::RedisOptions,
    server::server_redis::ServerRedis,
};
