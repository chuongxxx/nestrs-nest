use super::Server;
use crate::{RedisOptions, RpcContext, Transport, interfaces::redis_options::replyChannel};
use futures_util::StreamExt;
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use redis::{
    AsyncCommands, Client,
    aio::{MultiplexedConnection, PubSub},
};
use std::sync::Arc;
use tokio::{
    sync::{Mutex, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

struct Runtime {
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
}

#[derive(Clone)]
pub struct ServerRedis {
    server: Arc<Server>,
    options: RedisOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerRedis {
    pub fn new(server: Arc<Server>, options: RedisOptions) -> Self {
        Self {
            server,
            options,
            runtime: Arc::default(),
        }
    }
    pub async fn listen(&self) -> Result<(), String> {
        self.options.validate()?;
        let mut runtime = self.runtime.lock().await;
        if runtime
            .as_ref()
            .is_some_and(|runtime| !runtime.task.is_finished())
        {
            return Ok(());
        }
        let client = Client::open(self.options.url.as_str()).map_err(|error| error.to_string())?;
        let (publisher, subscriber) = timeout(self.options.timeout, async {
            let (publisher, mut subscriber) = tokio::try_join!(
                client.get_multiplexed_async_connection(),
                client.get_async_pubsub()
            )?;
            let patterns = self.server.patterns();
            if !patterns.is_empty() {
                subscriber.subscribe(patterns).await?;
            }
            Ok::<_, redis::RedisError>((publisher, subscriber))
        })
        .await
        .map_err(|_| "Redis transport startup timed out".to_owned())?
        .map_err(|error| error.to_string())?;
        let (shutdown, signal) = watch::channel(false);
        let server = self.server.clone();
        let options = self.options.clone();
        let task = tokio::spawn(async move {
            run(server, options, publisher, subscriber, signal).await;
        });
        *runtime = Some(Runtime { shutdown, task });
        Ok(())
    }
    pub async fn close(&self) -> Result<(), String> {
        let mut runtime = self.runtime.lock().await;
        if let Some(mut server) = runtime.take() {
            server.shutdown.send_replace(true);
            if timeout(self.options.timeout, &mut server.task)
                .await
                .is_err()
            {
                server.task.abort();
                let _ = server.task.await;
            }
        }
        Ok(())
    }
}

impl NativeTransport for ServerRedis {
    fn start(&self, _: NestApplicationContext) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.listen().await })
    }
    fn stop(&self) -> StreamFuture {
        let server = self.clone();
        Box::pin(async move { server.close().await })
    }
}

async fn run(
    server: Arc<Server>,
    options: RedisOptions,
    publisher: MultiplexedConnection,
    subscriber: PubSub,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut messages = subscriber.into_on_message();
    let mut workers = JoinSet::new();
    while !*shutdown.borrow() {
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = workers.join_next(), if !workers.is_empty() => {},
            message = messages.next(), if workers.len() < options.maxInFlight => {
                let Some(message) = message else { break };
                let payload = message.get_payload_bytes();
                if payload.len() > options.maxPayloadBytes { continue; }
                let channel = message.get_channel_name();
                let Ok(packet)=crate::IncomingRequestDeserializer::fromChannel(payload,channel) else{continue};
                let reply = replyChannel(channel);
                let context = RpcContext {
                    transport: Transport::REDIS, pattern: channel.into(),
                    metadata: packet.metadata.clone(), peer: None,
                };
                let (server, publisher) = (server.clone(), publisher.clone());
                let limit = options.maxPayloadBytes;
                workers.spawn(async move {
                    server.dispatch(packet, context, |response| {
                        let (mut publisher, reply) = (publisher.clone(), reply.clone());
                        async move {
                            let Ok(payload) = serde_json::to_vec(&response) else { return false };
                            if payload.len() > limit { return false; }
                            publisher.publish::<_, _, usize>(reply, payload).await.is_ok()
                        }
                    }).await;
                });
            }
        }
    }
    workers.shutdown().await;
}
