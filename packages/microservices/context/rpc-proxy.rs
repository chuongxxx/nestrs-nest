use crate::{ReadPacket, RpcContext, RpcException, Server, WritePacket};
use futures_util::StreamExt;
use std::future::Future;
impl Server {
    pub(crate) async fn dispatch<F, Fut>(
        &self,
        packet: ReadPacket,
        context: RpcContext,
        mut reply: F,
    ) -> bool
    where
        F: FnMut(WritePacket) -> Fut,
        Fut: Future<Output = bool>,
    {
        use nest_core::helpers::rethrow::invoke_callback;
        let Some(id) = packet.id.clone() else {
            return matches!(
                invoke_callback(|| self.handleEvent(packet, context)).await,
                Ok(Ok(()))
            );
        };
        let result = invoke_callback(|| self.handleMessage(packet, context.clone()))
            .await
            .unwrap_or_else(|_| Err(RpcException::internal()));
        let mut stream = match result {
            Ok(result) => result.intoStream(),
            Err(error) => {
                let Some(body) = self.exceptions.handle(error, &context).await else {
                    return false;
                };
                return reply(WritePacket::error(&id, body)).await;
            }
        };
        loop {
            let response = match invoke_callback(|| stream.next()).await {
                Ok(Some(Ok(value))) => WritePacket::next(&id, value),
                Ok(Some(Err(error))) => {
                    let Some(body) = self.exceptions.handle(error, &context).await else {
                        return false;
                    };
                    WritePacket::error(&id, body)
                }
                Ok(None) => WritePacket::complete(&id),
                Err(_) => {
                    let Some(body) = self
                        .exceptions
                        .handle(RpcException::internal(), &context)
                        .await
                    else {
                        return false;
                    };
                    WritePacket::error(&id, body)
                }
            };
            let complete = response.isDisposed;
            if !reply(response).await {
                return false;
            }
            if complete {
                return true;
            }
        }
    }
}
