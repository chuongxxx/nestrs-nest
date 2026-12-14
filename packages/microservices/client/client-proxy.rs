use crate::{PacketMetadata, RpcException};
use futures_util::{Stream, StreamExt};
use serde_json::Value;
use std::{future::Future, pin::Pin};

pub type ResponseStream = Pin<Box<dyn Stream<Item = Result<Value, RpcException>> + Send + 'static>>;
pub type ClientFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, RpcException>> + Send + 'a>>;
pub trait ClientProxy: Send + Sync {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        None
    }
    fn onPayload(
        &self,
        key: nest_common::interfaces::TransportEventKey,
        callback: nest_common::interfaces::TransportPayloadCallback,
    ) -> Result<(), String> {
        self.events()
            .ok_or("Transport events not supported")?
            .onPayload(key, callback);
        Ok(())
    }
    fn statusStream(
        &self,
    ) -> Result<std::pin::Pin<Box<dyn futures_util::Stream<Item = String> + Send>>, String> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let weak = tx.downgrade();
        self.status(std::sync::Arc::new(move |status| {
            if let Some(sender) = weak.upgrade() {
                let _ = sender.send(status.into());
            }
        }))?;
        Ok(Box::pin(futures_util::stream::unfold(
            (tx, rx),
            |(tx, mut rx)| async move {
                let status = rx.recv().await?;
                Some((status, (tx, rx)))
            },
        )))
    }
    fn on(
        &self,
        event: &str,
        callback: nest_common::interfaces::TransportEventCallback,
    ) -> Result<(), String> {
        let events = self.events().ok_or("Transport events not supported")?;
        events.on(event, callback);
        Ok(())
    }
    fn status(
        &self,
        callback: nest_common::interfaces::TransportEventCallback,
    ) -> Result<(), String> {
        self.on("status", callback)
    }

    fn connect(&self) -> ClientFuture<'_, ()>;
    fn close(&self) -> ClientFuture<'_, ()>;
    fn request(
        &self,
        pattern: Value,
        data: Value,
        metadata: PacketMetadata,
    ) -> ClientFuture<'_, ResponseStream>;
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()>;
    fn send(&self, pattern: Value, data: Value) -> ClientFuture<'_, Value> {
        Box::pin(async move {
            let mut stream = self.request(pattern, data, PacketMetadata::new()).await?;
            let mut last = None;
            while let Some(result) = stream.next().await {
                last = Some(result?);
            }
            last.ok_or_else(|| RpcException::new("RPC completed without a response"))
        })
    }
}
