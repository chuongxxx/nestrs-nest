use super::Server;
use crate::{
    MqttOptions, ReadPacket, RpcContext, Transport, WritePacket,
    interfaces::mqtt_options::{ready, replyTopic, subscribe},
};
use nest_core::{NativeTransport, NestApplicationContext, adapters::StreamFuture};
use rumqttc::v5::{AsyncClient, Event, EventLoop, Incoming};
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
pub struct ServerMqtt {
    pub events: crate::events::DriverEvents,
    server: Arc<Server>,
    options: MqttOptions,
    runtime: Arc<Mutex<Option<Runtime>>>,
}
impl ServerMqtt {
    pub fn new(server: Arc<Server>, options: MqttOptions) -> Self {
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
        self.options.validate().map_err(|error| error.to_string())?;
        let mut runtime = self.runtime.lock().await;
        if runtime
            .as_ref()
            .is_some_and(|runtime| !runtime.task.is_finished())
        {
            return Ok(());
        }
        let (client, mut driver) = self.options.session();
        let mut patterns = self.server.patterns();
        // Exact subscriptions take precedence, then the most specific wildcard.
        patterns.sort_by_key(|pattern| {
            (
                pattern.contains(['+', '#']),
                pattern.matches(['+', '#']).count(),
                std::cmp::Reverse(pattern.len()),
                pattern.clone(),
            )
        });
        timeout(self.options.timeout, async {
            ready(&mut driver, &self.events).await?;
            subscribe(&client, &mut driver, patterns.clone(), self.options.qos).await
        })
        .await
        .map_err(|_| "MQTT transport startup timed out".to_owned())?
        .map_err(|error| error.to_string())?;
        let (shutdown, signal) = watch::channel(false);
        let server = self.server.clone();
        let options = self.options.clone();
        let task = tokio::spawn(run(
            server,
            options,
            patterns,
            client,
            driver,
            signal,
            self.events.clone(),
        ));
        *runtime = Some(Runtime { shutdown, task });
        Ok(())
    }
    pub async fn close(&self) -> Result<(), String> {
        let result = self.close_inner().await;
        if let Err(error) = &result {
            self.events.failure(error)
        } else if self.events.status() != Some("closed") {
            self.events.transition("closed", "");
            self.events.emit("end", "end");
            self.events.emit("close", "close");
        }
        result
    }
    async fn close_inner(&self) -> Result<(), String> {
        let mut runtime = self.runtime.lock().await;
        if let Some(mut active) = runtime.take() {
            active.shutdown.send_replace(true);
            if timeout(self.options.timeout, &mut active.task)
                .await
                .is_err()
            {
                active.task.abort();
                let _ = active.task.await;
            }
        }
        Ok(())
    }
}
impl NativeTransport for ServerMqtt {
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
                crate::Transport::MQTT,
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
    options: MqttOptions,
    patterns: Vec<String>,
    mut client: AsyncClient,
    mut driver: EventLoop,
    mut shutdown: watch::Receiver<bool>,
    events: crate::events::DriverEvents,
) {
    let mut workers = JoinSet::new();
    while !*shutdown.borrow() {
        tokio::select! {
                   biased;
                   _ = shutdown.changed() => break,
                   _ = workers.join_next(), if !workers.is_empty() => {},
                   event = driver.poll() => {
                       match &event{
        Ok(Event::Incoming(packet))=>{events.emitPayload("packetreceive",packet.clone());events.emitText("packetreceive","incoming")},
        Ok(Event::Outgoing(packet))=>{events.emitPayload("packetsend",packet.clone());events.emitText("packetsend","outgoing")},
        Err(err)=>{events.failure(err);events.emit("offline","offline");},
        }
        let message = match event {
                           Ok(Event::Incoming(Incoming::Publish(message))) => message,

                           Ok(Event::Incoming(Incoming::Disconnect(reason)))=>{
                              events.transition("disconnected","");
                              events.emitPayload("disconnect",reason);events.emitText("disconnect","disconnected");continue
                           }
                           Err(_)=>{
                            events.transition("reconnecting","reconnect");
                            let mut delay=std::time::Duration::from_millis(100);
                            loop{
                              tokio::select!{_=shutdown.changed()=>{workers.shutdown().await;return},_=tokio::time::sleep(delay)=>{}}
                              let (new_client,mut new_driver)=options.session();
                              let reconnect=async{
                              ready(&mut new_driver,&events).await?;
                              subscribe(&new_client,&mut new_driver,patterns.clone(),options.qos).await
                              };
                              let result=tokio::select!{_=shutdown.changed()=>{workers.shutdown().await;return},result=timeout(options.timeout,reconnect)=>result};
                              if matches!(result,Ok(Ok(()))){driver=new_driver;client=new_client;break}
                              events.transition("reconnecting","reconnect");
                              delay=(delay*2).min(std::time::Duration::from_secs(5));
                            }
                            continue
                           },
                           Ok(_) =>continue,
                       };
                       if message.payload.len() > options.maxPayloadBytes || workers.len() >= options.maxInFlight {
                           continue;
                       }
                       let Ok(topic) = std::str::from_utf8(&message.topic) else { continue };
                       let Some(pattern) = patterns.iter().find(|pattern| topicMatches(pattern, topic)) else { continue };
                       let mut packet = match serde_json::from_slice::<ReadPacket>(&message.payload) {
                           Ok(packet) => packet,
                           Err(_) if topic.ends_with("/reply") && serde_json::from_slice::<WritePacket>(&message.payload).is_ok() => continue,
                           Err(_) => ReadPacket {
                               pattern: topic.into(),
                               data: serde_json::from_slice(&message.payload).unwrap_or_else(|_| String::from_utf8_lossy(&message.payload).into_owned().into()),
                               metadata: Default::default(), id: None,
                           },
                       };
                       if let Some(properties) = &message.properties {
                           packet.metadata.extend(crate::toPacketMetadata(properties.user_properties.iter().map(|(k,v)|(k.as_str(),Some(v.as_str())))));
                       }
                       let context = RpcContext {
               args:crate::BaseRpcContext::new(vec![Arc::new(topic.to_owned()),Arc::new(message.clone())]),
                           transport: Transport::MQTT, pattern: pattern.clone(),
                           metadata: packet.metadata.clone(), peer: None,
                       };
                       let reply = replyTopic(topic);
                       let (server, client) = (server.clone(), client.clone());
                       let (qos, limit) = (options.qos, options.maxPayloadBytes);
                       workers.spawn(async move {
                           server.dispatch(packet, context, |packet| {
                               let (client, reply) = (client.clone(), reply.clone());
                               async move {
                                   let Ok(payload) = serde_json::to_vec(&packet) else { return false };
                                   payload.len() <= limit && client.publish(reply, qos, false, payload).await.is_ok()
                               }
                           }).await;
                       });
                   }
               }
    }
    workers.shutdown().await;
}

fn topicMatches(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && filter.starts_with(['+', '#']) {
        return false;
    }
    let mut levels = topic.split('/');
    for part in filter.split('/') {
        if part == "#" {
            return true;
        }
        let Some(level) = levels.next() else {
            return false;
        };
        if part != "+" && part != level {
            return false;
        }
    }
    levels.next().is_none()
}
