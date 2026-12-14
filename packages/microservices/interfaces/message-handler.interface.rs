use crate::{RpcContext, RpcException, RpcResult};
use serde_json::Value;
use std::{future::Future, pin::Pin, sync::Arc};
pub type HandlerFuture = Pin<Box<dyn Future<Output = Result<RpcResult, RpcException>> + Send>>;
pub type MessageHandler = Arc<dyn Fn(Value, RpcContext) -> HandlerFuture + Send + Sync>;
