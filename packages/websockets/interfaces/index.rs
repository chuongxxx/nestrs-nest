#[path = "websockets-entrypoint-metadata.interface.rs"]
mod entrypoint;
#[path = "gateway-client.interface.rs"]
pub mod gateway_client;
#[path = "gateway-metadata.interface.rs"]
mod gateway_metadata;
#[path = "nest-gateway.interface.rs"]
mod nest_gateway;
pub use entrypoint::WebsocketEntrypointMetadata;
pub use gateway_metadata::GatewayMetadata;
pub use nest_gateway::NestGateway;
#[path = "hooks/index.rs"]
pub mod hooks;
#[path = "server-and-event-streams-host.interface.rs"]
pub(crate) mod streams;
#[path = "web-socket-server.interface.rs"]
pub mod web_socket_server;
pub use hooks::*;
pub use web_socket_server::WebSocketServer;
#[path = "ws-response.interface.rs"]
pub mod ws_response;
pub use gateway_client::{GatewayClient, GatewayContext, GatewayRoomAction};
pub use ws_response::{GatewayReply, WsResponse};
