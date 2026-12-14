#![allow(non_snake_case)]

#[path = "adapters/index.rs"]
pub mod adapters;
#[path = "utils/has-repeated-binary.util.rs"]
pub mod has_repeated_binary;
#[path = "utils/merge-map-bounded.util.rs"]
mod merge_map_bounded;
pub use adapters::{IoAdapter, IoAdapterOptions};
pub use socketioxide::SocketIo;
