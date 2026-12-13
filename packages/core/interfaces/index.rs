#[path = "module-definition.interface.rs"]
pub mod module_definition_interface;
#[path = "module-override.interface.rs"]
pub mod module_override_interface;
pub use module_definition_interface::*;
pub use module_override_interface::*;
#[path = "native-transport.interface.rs"]
pub mod native_transport_interface;
pub use native_transport_interface::{
    ConnectedMicroservice, ConnectedTransport, HybridApplicationOptions, NativeMicroservice, NativeTransport,
    NativeWebSocketAdapter, CommonWebSocketAdapter, TransportState,
};

#[path = "common-integration.rs"]
mod common_integration;
