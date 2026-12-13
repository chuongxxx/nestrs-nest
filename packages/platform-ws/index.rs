#![forbid(unsafe_code)]
#![allow(non_snake_case)]
#[path = "adapters/index.rs"]
pub mod adapters;
pub use adapters::{WsAdapter, WsAdapterOptions, WsMessageParser, defaultMessageParser};
