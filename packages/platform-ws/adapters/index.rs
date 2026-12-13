#[path = "ws-adapter.rs"]
pub mod ws_adapter;
pub use ws_adapter::{WsAdapter, WsAdapterOptions, WsMessageParser, defaultMessageParser};
