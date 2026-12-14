use super::Server;
use crate::nats_driver::{Client, Message};
use crate::{NatsOptions, NatsRequestJSONDeserializer, ReadPacket, RpcContext, Transport};
use futures_util::{StreamExt, stream::SelectAll};
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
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
pub struct ServerNats {
    pub events: crate::events::DriverEvents,
    server: Arc<Server>,
    options: NatsOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerNats {
    pub fn new(server: Arc<Server>, options: NatsOptions) -> Self {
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
                self.events.connected();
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
        let (client, messages) = timeout(self.options.timeout, async {
            let client = self.options.connect(self.events.clone()).await?;
            let mut messages = SelectAll::new();
            for subject in self.server.patterns() {
                let result = match &self.options.queue {
                    Some(queue) => client.queue_subscribe(subject.clone(), queue.clone()).await,
                    None => client.subscribe(subject.clone()).await,
                };
                let subscriber = result.map_err(|error| error.to_string())?;
                messages.push(subscriber.map(move |message| (subject.clone(), message)));
            }
            client.flush().await.map_err(|error| error.to_string())?;
            Ok::<_, String>((client, messages))
        })
        .await
        .map_err(|_| "NATS transport startup timed out".to_owned())??;
        let (shutdown, signal) = watch::channel(false);
        let server = self.server.clone();
        let options = self.options.clone();
        let task = tokio::spawn(run(server, options, client, messages, signal));
        *runtime = Some(Runtime { shutdown, task });
        Ok(())
    }
    pub async fn close(&self) -> Result<(), String> {
        let result = self.close_inner().await;
        if let Err(error) = &result {
            self.events.failure(error)
        } else if self.events.status() != Some("disconnected") {
            self.events.disconnected();
            self.events.emit("close", "close");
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
impl NativeTransport for ServerNats {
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
                crate::Transport::NATS,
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
    options: NatsOptions,
    client: Client,
    mut messages: impl futures_util::Stream<Item = (String, Message)> + Unpin,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut workers = JoinSet::new();
    let mut subscriptions_open = true;
    while !*shutdown.borrow() {
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = workers.join_next(), if !workers.is_empty() => {},
            message = messages.next(), if subscriptions_open && workers.len() < options.maxInFlight => {
                let Some((pattern, message)) = message else {
                    subscriptions_open = false;
                    continue;
                };
                if message.payload.len() > options.maxPayloadBytes { continue; }
                let server = server.clone();
                let client = client.clone();
                workers.spawn(handleMessage(server, client, pattern, message, options.maxPayloadBytes));
            }
        }
    }
    workers.shutdown().await;
}

async fn handleMessage(
    server: Arc<Server>,
    client: Client,
    pattern: String,
    message: Message,
    maxPayloadBytes: usize,
) {
    let mut packet = match serde_json::from_slice::<ReadPacket>(&message.payload) {
        Ok(packet) => packet,
        Err(_)
            if serde_json::from_slice(&message.payload)
                .is_ok_and(|value| NatsRequestJSONDeserializer::isReply(&value)) =>
        {
            return;
        }
        Err(_) => ReadPacket {
            pattern: message.subject.as_str().into(),
            data: serde_json::from_slice(&message.payload).unwrap_or_else(|_| {
                String::from_utf8_lossy(&message.payload)
                    .into_owned()
                    .into()
            }),
            id: None,
            metadata: Default::default(),
        },
    };
    if packet.id.is_some() && message.reply.is_none() {
        return;
    }
    if let Some(headers) = &message.headers {
        for (name, values) in headers.iter() {
            if values.len() == 1
                && let Some(value) = values.first()
            {
                packet.metadata.insert(name.to_string(), value.to_string());
            }
        }
    }
    let context = RpcContext {
        args: crate::BaseRpcContext::new(vec![
            Arc::new(message.subject.to_string()),
            Arc::new(message.headers.clone()),
        ]),
        transport: Transport::NATS,
        pattern,
        metadata: packet.metadata.clone(),
        peer: None,
    };
    server
        .dispatch(packet, context, |packet| {
            let (client, reply) = (client.clone(), message.reply.clone());
            async move {
                let Some(reply) = reply else { return false };
                let Ok(payload) = serde_json::to_vec(&packet) else {
                    return false;
                };
                payload.len() <= maxPayloadBytes
                    && client.publish(reply, payload.into()).await.is_ok()
            }
        })
        .await;
}
