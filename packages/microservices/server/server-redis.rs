use super::Server;
use crate::{
    RedisOptions, RpcContext, Transport,
    interfaces::redis_options::{self, Subscription, replyChannel},
};
use futures_util::StreamExt;
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use redis::{AsyncCommands, Client, aio::MultiplexedConnection};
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
    pub events: crate::events::DriverEvents,
    server: Arc<Server>,
    options: RedisOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerRedis {
    pub fn new(server: Arc<Server>, options: RedisOptions) -> Self {
        Self {
            events: Default::default(),
            server,
            options,
            runtime: Arc::default(),
        }
    }
    pub fn on(&self, event: &str, callback: nest_common::interfaces::TransportEventCallback) {
        self.events.on(event, callback)
    }
    pub async fn listen(&self) -> Result<(), String> {
        let result = self.listen_inner().await;
        match &result {
            Ok(_address) => {
                let was = self.events.status();
                self.events.transition("connected", "");
                if was != Some("connected") {
                    self.events.emit("connect", "pub");
                    self.events.emit("ready", "pub");
                    self.events.emit("connect", "sub");
                    self.events.emit("ready", "sub");
                }
            }
            Err(err) => self.events.failure(err),
        }
        result
    }
    async fn listen_inner(&self) -> Result<(), String> {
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
            tokio::try_join!(
                redis_options::publisher(&client, self.events.clone()),
                redis_options::subscriber(&client, self.events.clone(), self.server.patterns()),
            )
        })
        .await
        .map_err(|_| "Redis transport startup timed out".to_owned())?
        .map_err(|error| error.to_string())?;
        let (shutdown, signal) = watch::channel(false);
        let server = self.server.clone();
        let options = self.options.clone();
        let events = self.events.clone();
        let task = tokio::spawn(async move {
            let mut stop = signal;
            let (mut publisher, mut subscriber) = (publisher, subscriber);
            loop {
                run(
                    server.clone(),
                    options.clone(),
                    publisher,
                    subscriber,
                    stop.clone(),
                )
                .await;
                if *stop.borrow() {
                    break;
                }
                events.disconnected();
                events.emit("close", "sub");
                events.transition("reconnecting", "");
                events.emit("reconnecting", "sub");
                let mut delay = std::time::Duration::from_millis(100);
                loop {
                    tokio::select! {_=stop.changed()=>return,_=tokio::time::sleep(delay)=>{}}
                    let open = async {
                        tokio::try_join!(
                            redis_options::publisher(&client, events.clone()),
                            redis_options::subscriber(&client, events.clone(), server.patterns()),
                        )
                    };
                    let result = tokio::select! {_=stop.changed()=>return,result=timeout(options.timeout,open)=>result};
                    match result {
                        Ok(Ok(pair)) => {
                            (publisher, subscriber) = pair;
                            events.transition("connected", "");
                            events.emit("connect", "sub");
                            events.emit("ready", "sub");
                            break;
                        }
                        Ok(Err(err)) => events.emit("error", &err.to_string()),
                        Err(_) => events.emit("error", "Redis reconnect timed out"),
                    }
                    delay = (delay * 2).min(std::time::Duration::from_secs(3));
                }
            }
        });
        *runtime = Some(Runtime { shutdown, task });
        Ok(())
    }
    pub async fn close(&self) -> Result<(), String> {
        let result = self.close_inner().await;
        if let Err(error) = &result {
            self.events.failure(error)
        } else if self.events.status() != Some("disconnected") {
            self.events.disconnected();
            for role in ["pub", "sub"] {
                self.events.emit("close", role);
                self.events.emit("end", role);
            }
        }
        result
    }
    async fn close_inner(&self) -> Result<(), String> {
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
    fn onTransportPayload(
        &self,
        key: nest_common::interfaces::TransportEventKey,
        callback: nest_common::interfaces::TransportPayloadCallback,
    ) -> bool {
        self.events.onPayload(key, callback);
        true
    }
    fn onTransportEvent(
        &self,
        event: &str,
        callback: nest_common::interfaces::TransportEventCallback,
    ) -> bool {
        if matches!(
            event,
            "registered" | "starting" | "running" | "stopping" | "failed"
        ) {
            return false;
        }
        self.events.on(event, callback);
        true
    }
    fn start(&self, app: NestApplicationContext) -> StreamFuture {
        let mut server = self.clone();
        Box::pin(async move {
            server.server = crate::MicroservicesModule::setupListeners(
                &app,
                &server.server,
                crate::Transport::REDIS,
            )?;
            server.listen().await
        })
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
    mut messages: Subscription,
    mut shutdown: watch::Receiver<bool>,
) {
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
        args:crate::BaseRpcContext::new(vec![Arc::new(channel.to_owned()),Arc::new(packet.metadata.clone())]),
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
