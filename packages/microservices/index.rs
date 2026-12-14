#![forbid(unsafe_code)]
#![allow(non_snake_case)]
#[cfg(feature = "nats")]
#[path = "vendor/nats/mod.rs"]
mod nats_driver;
#[path = "factories/rpc-params-factory.rs"]
pub mod params_factory;
pub use client::client_proxy_factory::{ClientOptions, ClientProxyFactory};
pub use nest_core::NativeTransport;
pub use server::server_factory::{MicroserviceOptions, ServerFactory};
#[cfg(feature = "grpc")]
pub use {
    client::client_grpc::ClientGrpc, interfaces::grpc_options::GrpcOptions,
    server::server_grpc::ServerGrpc,
};
#[cfg(feature = "kafka")]
pub use {
    client::client_kafka::ClientKafka, interfaces::kafka_options::KafkaOAuthProvider,
    interfaces::kafka_options::KafkaOAuthToken, interfaces::kafka_options::KafkaOptions,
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
#[path = "errors/index.rs"]
pub mod errors;
pub use errors::*;
#[path = "module/index.rs"]
pub mod module;
pub use module::*;

#[cfg(feature = "kafka")]
pub use helpers::kafka_parser::KafkaParser;
#[cfg(feature = "kafka")]
pub use serializers::kafka_request_serializer::KafkaRequestSerializer;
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
#[path = "listener-metadata-explorer.rs"]
pub mod listener_metadata_explorer;
#[path = "listeners-controller.rs"]
pub mod listeners_controller;
#[path = "server/index.rs"]
pub mod server;
pub use client::{ClientProxy, ClientTCP, ClientTcpOptions, ResponseStream};
pub use ctx_host::*;
pub use enums::{GrpcStatus, Transport};
pub use exceptions::*;
#[path = "context/exception-filters-context.rs"]
mod exception_filters_context;
pub use exception_filters_context::RpcFilter;
pub use listener_metadata_explorer::ListenerMetadataExplorer;
pub use listeners_controller::{IntoRpcReply, ListenersController};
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

#[path = "constants.rs"]
pub mod constants;

#[path = "tokens.rs"]
pub mod tokens;

#[path = "events/index.rs"]
pub mod events;

#[path = "serializers/index.rs"]
pub mod serializers;

pub use interfaces::serializer::Serializer;
pub use serializers::IdentitySerializer;
#[cfg(feature = "mqtt")]
pub use serializers::MqttRecordSerializer;
#[cfg(feature = "nats")]
pub use serializers::NatsRecordSerializer;
#[cfg(feature = "rmq")]
pub use serializers::RmqRecordSerializer;
#[cfg(feature = "kafka")]
pub use serializers::kafka_request_serializer;

#[path = "deserializers/index.rs"]
pub mod deserializers;

pub use deserializers::*;
pub use interfaces::deserializer::Deserializer;

#[path = "record-builders/index.rs"]
pub mod record_builders;

#[cfg(feature = "mqtt")]
pub use record_builders::mqtt::{MqttRecord, MqttRecordBuilder, MqttRecordOptions};
#[cfg(feature = "nats")]
pub use record_builders::nats::{NatsRecord, NatsRecordBuilder};
#[cfg(feature = "rmq")]
pub use record_builders::rmq::{RmqRecord, RmqRecordBuilder, RmqRecordOptions};

#[cfg(feature = "grpc")]
#[path = "external/grpc-options.interface.rs"]
pub mod external_grpc;

#[cfg(feature = "kafka")]
#[path = "external/kafka.interface.rs"]
pub mod external_kafka;

#[cfg(feature = "redis")]
#[path = "external/redis.interface.rs"]
pub mod external_redis;

#[cfg(feature = "mqtt")]
#[path = "external/mqtt-options.interface.rs"]
pub mod external_mqtt;

#[cfg(feature = "rmq")]
#[path = "external/rmq-url.interface.rs"]
pub mod external_rmq;

#[path = "external/nats-codec.interface.rs"]
pub mod external_nats;

#[path = "container.rs"]
pub mod container;

pub use container::*;

#[path = "microservices-module.rs"]
pub mod microservices_module;

pub use microservices_module::*;

#[path = "nest-microservice.rs"]
pub mod nest_microservice;

pub use nest_microservice::*;

#[path = "context/rpc-proxy.rs"]
pub mod rpc_proxy;

pub use enums::{PatternHandler, RpcParamtype};

#[path = "context/rpc-metadata-constants.rs"]
pub mod rpc_metadata_constants;

pub use interfaces::pattern::*;

pub use interfaces::pattern_metadata::*;

pub use interfaces::microservice_entrypoint_metadata::*;

#[path = "decorators/index.rs"]
pub mod decorators;

pub use decorators::{
    Client, Ctx, EventPattern, GrpcMethodStreamingType, GrpcService, MessagePattern, Payload,
    createGrpcMethodMetadata,
};

#[cfg(feature = "grpc")]
pub use helpers::grpc_helpers::*;

#[cfg(feature = "kafka")]
pub use helpers::kafka_logger::*;

#[cfg(feature = "kafka")]
pub use helpers::kafka_reply_partition_assigner::*;

#[cfg(feature = "kafka")]
pub use interfaces::client_kafka_proxy::ClientKafkaProxy;

#[cfg(feature = "grpc")]
pub use helpers::grpc_dynamic::*;

#[cfg(feature = "kafka")]
pub use helpers::kafka_oauth::{KafkaClientContext, KafkaConsumer, KafkaProducer};

#[cfg(feature = "redis")]
pub use interfaces::redis_options::RedisWarning;
