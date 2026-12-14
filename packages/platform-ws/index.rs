#![forbid(unsafe_code)]
#![allow(non_snake_case)]
#[path = "adapters/index.rs"]
pub mod adapters;
#[path = "utils/merge-map-bounded.util.rs"]
mod merge_map_bounded;
pub use adapters::{WsAdapter, WsAdapterOptions, WsMessageParser, defaultMessageParser};
