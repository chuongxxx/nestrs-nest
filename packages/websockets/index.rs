#![forbid(unsafe_code)]
#![allow(non_snake_case)]
#[path = "adapters/index.rs"]
pub mod adapters;
pub mod constants;
#[path = "exceptions/index.rs"]
pub mod exceptions;
pub mod gateway;
#[path = "socket-module.rs"]
pub mod socket_module;
pub use adapters::AbstractWsAdapter;
pub use socket_module::SocketModule;
#[path = "errors/index.rs"]
pub mod errors;
pub mod internal;
#[path = "utils/index.rs"]
pub mod utils;
#[path = "enums/ws-paramtype.enum.rs"]
pub mod ws_paramtype;
pub use ws_paramtype::WsParamtype;
#[path = "factories/server-and-event-streams-factory.rs"]
pub mod server_and_event_streams_factory;
#[path = "context/ws-metadata-constants.rs"]
pub mod ws_metadata_constants;
pub use interfaces::{GatewayMetadata, NestGateway, WebsocketEntrypointMetadata};
#[path = "context/exception-filters-context.rs"]
pub mod exception_filters_context;
#[path = "sockets-container.rs"]
pub mod sockets_container;
#[path = "context/ws-proxy.rs"]
pub mod ws_proxy;
pub use exception_filters_context::WsFilter;
pub use exceptions::WsExceptionsHandler;
#[path = "socket-server-provider.rs"]
pub mod socket_server_provider;
pub use interfaces::{OnGatewayConnection, OnGatewayDisconnect, OnGatewayInit, WebSocketServer};
#[path = "decorators/index.rs"]
pub mod decorators;
#[path = "utils/merge-map-bounded.util.rs"]
pub mod merge_map_bounded;
#[path = "factories/ws-params-factory.rs"]
pub mod params_factory;
pub use decorators::*;
#[path = "gateway-metadata-explorer.rs"]
pub mod gateway_metadata_explorer;
pub use gateway_metadata_explorer::{GatewayMetadataExplorer, IntoGatewayReply};
#[path = "context/ws-context-creator.rs"]
pub mod ws_context_creator;
pub use ws_context_creator::WsContextCreator;
#[path = "interfaces/index.rs"]
pub mod interfaces;
#[path = "web-sockets-controller.rs"]
pub mod web_sockets_controller;
pub use exceptions::{BaseWsExceptionFilter, WsException};
pub use gateway::{Gateway, GatewayHandler, GatewayHook};
pub use interfaces::{GatewayClient, GatewayContext, GatewayRoomAction, GatewayReply, WsResponse};
pub use web_sockets_controller::WebSocketsController;

#[path = "dedicated-listener.rs"]
pub mod dedicated_listener;

pub use dedicated_listener::{DedicatedListener, ListenerOptions};
pub use tokio_rustls::rustls;
