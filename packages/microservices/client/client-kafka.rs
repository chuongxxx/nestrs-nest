use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::{
    KafkaOptions, PacketMetadata, RpcException,
    interfaces::kafka_options::{
        CORRELATION_ID, REPLY_PARTITION, REPLY_TOPIC, headerValue, kafkaError, validateTopic,
    },
    transformPatternToRoute,
};
use futures_util::stream;
use rdkafka::{
    Message,
    consumer::Consumer,
    message::{Header, OwnedHeaders},
    producer::{FutureRecord, Producer},
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout_at},
};
use uuid::Uuid;

use std::{collections::HashMap, sync::Mutex as SyncMutex};
use tokio::sync::mpsc;
type Replies = Arc<
    SyncMutex<
        HashMap<
            String,
            (
                String,
                mpsc::Sender<Result<crate::WritePacket, RpcException>>,
            ),
        >,
    >,
>;
struct Connection {
    membership: Option<watch::Receiver<Option<crate::helpers::kafka_group::Membership>>>,
    replies: Replies,
    group_task: Option<tokio::task::JoinHandle<()>>,
    worker: Option<tokio::task::JoinHandle<()>>,
    producer: crate::KafkaProducer,
    consumer: Option<Arc<crate::KafkaConsumer>>,
    closed: watch::Sender<bool>,
}
struct Pending {
    replies: Replies,
    rx: mpsc::Receiver<Result<crate::WritePacket, RpcException>>,
    id: String,
    closed: watch::Receiver<bool>,
    deadline: Instant,
    finished: bool,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Pending {
    fn drop(&mut self) {
        self.replies.lock().unwrap().remove(&self.id);
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.closed.send_replace(true);
        if let Some(task) = self.group_task.take() {
            task.abort();
        }
        if let Some(worker) = self.worker.take() {
            worker.abort();
        }
    }
}
pub struct ClientKafka {
    assignments: watch::Sender<crate::PreviousAssignment>,
    events: crate::events::DriverEvents,
    options: KafkaOptions,
    subscriptions: std::sync::RwLock<std::collections::BTreeSet<String>>,
    connection: Mutex<Option<Connection>>,
    requests: Arc<Semaphore>,
}
impl ClientKafka {
    pub fn new(options: KafkaOptions) -> Result<Self, RpcException> {
        options.validate()?;
        let capacity = options.maxInFlight;
        Ok(Self {
            events: Default::default(),
            assignments: watch::channel(Default::default()).0,
            options,
            subscriptions: Default::default(),
            connection: Mutex::new(None),
            requests: Arc::new(Semaphore::new(capacity)),
        })
    }
    pub fn subscribeToResponseOf(&self, pattern: Value) {
        self.subscriptions
            .write()
            .unwrap()
            .insert(Self::getResponsePatternName(&transformPatternToRoute(
                &pattern,
            )));
    }
    pub fn getConsumerAssignments(&self) -> crate::PreviousAssignment {
        self.assignments.borrow().clone()
    }
    async fn partition(
        &self,
        topic: &str,
        mut closed: watch::Receiver<bool>,
    ) -> Result<i32, RpcException> {
        let mut assignments = self.assignments.subscribe();
        loop {
            if *closed.borrow() {
                return Err(disconnected());
            }
            if let Some(p) = assignments.borrow_and_update().get(topic).copied() {
                return Ok(p);
            }
            tokio::select! {_=closed.changed()=>return Err(disconnected()),result=assignments.changed()=>{result.map_err(|_|disconnected())?;}}
        }
    }
    pub async fn currentProducer(&self) -> Option<crate::KafkaProducer> {
        self.connection
            .lock()
            .await
            .as_ref()
            .map(|v| v.producer.clone())
    }
    pub async fn currentConsumer(&self) -> Option<Arc<crate::KafkaConsumer>> {
        self.connection.lock().await.as_ref()?.consumer.clone()
    }

    pub(crate) async fn commitGroup(
        &self,
        offsets: &rdkafka::TopicPartitionList,
    ) -> Result<bool, RpcException> {
        let membership = {
            let guard = self.connection.lock().await;
            let Some(rx) = guard.as_ref().and_then(|conn| conn.membership.as_ref()) else {
                return Ok(false);
            };
            let value = rx.borrow().clone();
            value.ok_or_else(|| RpcException::new("Kafka group is rebalancing"))?
        };
        tokio::time::timeout(self.options.timeout, membership.commit(offsets.clone()))
            .await
            .map_err(kafkaError)?
            .map_err(kafkaError)?;
        Ok(true)
    }
    pub fn getResponsePatternName(pattern: &str) -> String {
        format!("{pattern}.reply")
    }
    async fn producer(
        &self,
    ) -> Result<(crate::KafkaProducer, watch::Receiver<bool>), RpcException> {
        let mut current = self.connection.lock().await;
        if let Some(existing) = current
            .as_ref()
            .filter(|v| v.worker.as_ref().is_none_or(|t| !t.is_finished()))
        {
            return Ok((existing.producer.clone(), existing.closed.subscribe()));
        }
        let group = format!("{}-client", self.options.groupId);
        let context = crate::KafkaClientContext::fromOptions(&self.options).await?;
        let producer: crate::KafkaProducer = self
            .options
            .config(&group)
            .create_with_context(context.clone())
            .map_err(kafkaError)?;
        let (closed, signal) = watch::channel(false);
        let topics = self.subscriptions.read().unwrap().clone();
        let replies = Replies::default();
        let mut connection = Connection {
            membership: None,
            producer: producer.clone(),
            consumer: None,
            closed,
            worker: None,
            group_task: None,
            replies: replies.clone(),
        };
        if !topics.is_empty() {
            for topic in &topics {
                validateTopic(topic)?
            }

            let config = self.options.config(&group);
            let consumer = Arc::new(
                config
                    .create_with_context::<_, crate::KafkaConsumer>(context.clone())
                    .map_err(kafkaError)?,
            );
            let nest_protocol = !self
                .options
                .properties
                .contains_key("partition.assignment.strategy");
            self.assignments.send_replace(Default::default());
            if nest_protocol {
                let (membership, rx) = watch::channel(None);
                connection.membership = Some(rx);
                let security = crate::helpers::kafka_group::Security::new(
                    &self.options.security_properties(),
                    context,
                )
                .map_err(kafkaError)?;
                let coordinator = crate::helpers::kafka_group::Group {
                    security,
                    membership,
                    brokers: self.options.brokers.clone(),
                    group,
                    topics: topics.into_iter().collect(),
                    consumer: consumer.clone(),
                    events: self.events.clone(),
                    assignments: self.assignments.clone(),
                };
                connection.group_task = Some(tokio::spawn(coordinator.run(signal.clone())));
            } else {
                consumer
                    .subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())
                    .map_err(kafkaError)?;
            }
            connection.consumer = Some(consumer.clone());
            connection.worker = Some(tokio::spawn(readReplies(
                consumer,
                nest_protocol,
                signal.clone(),
                self.assignments.clone(),
                replies,
                self.options.maxPayloadBytes,
                self.events.clone(),
            )));
        }
        *current = Some(connection);
        Ok((producer, signal))
    }
}
async fn readReplies(
    consumer: Arc<crate::KafkaConsumer>,
    nest_protocol: bool,
    mut stop: watch::Receiver<bool>,
    assignments: watch::Sender<crate::PreviousAssignment>,
    replies: Replies,
    limit: usize,
    events: crate::events::DriverEvents,
) {
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    if !nest_protocol {
        events.transition("rebalancing", "rebalancing");
    }
    loop {
        tokio::select! {
        biased;
        _=stop.changed()=>break,
        _=tick.tick(),if !nest_protocol=>{
        let Ok(owned)=consumer.assignment()else{continue};
        let next=crate::KafkaReplyPartitionAssigner::owned(&owned);
        let changed=next!=*assignments.borrow();
        if changed{
        events.transition("rebalancing","rebalancing");
        let ready=!next.is_empty();assignments.send_replace(next);
        if ready{events.connected()}
        }
        },
        received=consumer.recv()=>{
        let message=match received{Ok(m)=>m,Err(err)=>{events.emit("error",&err.to_string());continue}};
        let Some(id)=headerValue(&message,CORRELATION_ID)else{continue};
        let sink=replies.lock().unwrap().get(id).filter(|(topic,_)|topic==message.topic()).map(|(_,tx)|tx.clone());
        let Some(sink)=sink else{continue};
        let packet=if crate::KafkaParser::getMessageSize(&message)>limit{Err(RpcException::new("Kafka reply exceeds the configured size limit"))}else{
        let Some(value)=crate::KafkaResponseDeserializer::deserialize(&message)else{continue};Ok(value)
        };
        // The group heartbeat runs independently. Preserve order and apply
        // backpressure instead of discarding a reply when the reader is slow.
        tokio::select!{_=stop.changed()=>break, result=sink.send(packet)=>if result.is_err(){replies.lock().unwrap().remove(id);}}
        }
        }
    }
}
impl ClientProxy for ClientKafka {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        Some(&self.events)
    }
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                deadline(Instant::now() + self.options.timeout, async {
                    let (producer, closed) = self.producer().await?;
                    let topics = self.subscriptions.read().unwrap().clone();
                    for topic in topics {
                        self.partition(&topic, closed.clone()).await?;
                    }
                    let limit = self.options.timeout;
                    tokio::task::spawn_blocking(move || {
                        producer
                            .client()
                            .fetch_metadata(None, limit)
                            .map(|_| ())
                            .map_err(kafkaError)
                    })
                    .await
                    .map_err(kafkaError)?
                })
                .await
            }))
            .await;
            match &result {
                Ok(()) => {
                    self.events.connected();
                }
                Err(err) => self.events.failure(err),
            }
            result
        })
    }
    fn close(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                let mut current = self.connection.lock().await;
                if let Some(mut connection) = current.take() {
                    connection.closed.send_replace(true);
                    if let Some(task) = connection.group_task.take() {
                        let _ = task.await;
                    }
                    if let Some(worker) = connection.worker.take() {
                        let _ = worker.await;
                    }
                    if let Some(consumer) = connection.consumer.take() {
                        consumer.unsubscribe();
                        tokio::task::spawn_blocking(move || drop(consumer))
                            .await
                            .map_err(kafkaError)?;
                    }
                    self.assignments.send_replace(Default::default());
                    drop(current);
                    self.events.transition("stopped", "stop");
                }
                Ok(())
            }))
            .await;
            match &result {
                Ok(()) => {
                    self.events.disconnected();
                }
                Err(err) => self.events.failure(err),
            }
            result
        })
    }
    fn request(
        &self,
        pattern: Value,
        data: Value,
        metadata: PacketMetadata,
    ) -> ClientFuture<'_, ResponseStream> {
        Box::pin(async move {
            let time = Instant::now() + self.options.timeout;
            let topic = transformPatternToRoute(&pattern);
            validateTopic(&topic)?;
            let responseTopic = Self::getResponsePatternName(&topic);
            validateTopic(&responseTopic)?;
            {
                let subscriptions = self.subscriptions.read().unwrap();
                if !subscriptions.contains(&responseTopic) {
                    return Err(RpcException::new(format!(
                        "No subscription to {responseTopic}"
                    )));
                }
            }
            let mut payload = crate::KafkaRequestSerializer::serialize(
                data,
                metadata,
                self.options.maxPayloadBytes,
            )?;
            let id = Uuid::new_v4().to_string();
            deadline(time, async {
                let permit = self
                    .requests
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| disconnected())?;
                let (producer, mut closed) = self.producer().await?;
                let partition = self
                    .partition(&responseTopic, closed.clone())
                    .await?
                    .to_string();
                let headers = std::mem::take(&mut payload.headers)
                    .insert(Header {
                        key: CORRELATION_ID,
                        value: Some(id.as_str()),
                    })
                    .insert(Header {
                        key: REPLY_TOPIC,
                        value: Some(responseTopic.as_str()),
                    })
                    .insert(Header {
                        key: REPLY_PARTITION,
                        value: Some(partition.as_str()),
                    });
                let (tx, rx) = mpsc::channel(128);
                let replies = {
                    let state = self.connection.lock().await;
                    let live = state.as_ref().ok_or_else(disconnected)?;
                    if !closed.same_channel(&live.closed.subscribe()) {
                        return Err(disconnected());
                    }
                    live.replies.clone()
                };
                replies
                    .lock()
                    .unwrap()
                    .insert(id.clone(), (responseTopic, tx));
                let pending = Pending {
                    replies,
                    rx,
                    id,
                    closed: closed.clone(),
                    deadline: time,
                    finished: false,
                    _permit: permit,
                };
                tokio::select! {
                biased;
                _=closed.changed()=>return Err(disconnected()),
                result=publish(&producer,&topic,&payload,headers,self.options.timeout)=>result?,
                }
                Ok(Box::pin(stream::unfold(pending, nextResponse)) as ResponseStream)
            })
            .await
        })
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let topic = transformPatternToRoute(&pattern);
            validateTopic(&topic)?;
            let mut payload = crate::KafkaRequestSerializer::serialize(
                data,
                metadata,
                self.options.maxPayloadBytes,
            )?;
            let headers = std::mem::take(&mut payload.headers);
            deadline(Instant::now() + self.options.timeout, async {
                let (producer, mut closed) = self.producer().await?;
                tokio::select! {
                    biased;
                    _ = closed.changed() => Err(disconnected()),
                    result = publish(&producer, &topic, &payload, headers, self.options.timeout) => result,
                }
            }).await
        })
    }
}

async fn publish(
    producer: &crate::KafkaProducer,
    topic: &str,
    payload: &crate::kafka_request_serializer::KafkaRequest,
    headers: OwnedHeaders,
    timeout: Duration,
) -> Result<(), RpcException> {
    let mut record = FutureRecord::<[u8], [u8]>::to(topic).headers(headers);
    if let Some(key) = payload.key.as_deref() {
        record = record.key(key);
    }
    if let Some(partition) = payload.partition {
        record = record.partition(partition);
    }
    if let Some(timestamp) = payload.timestamp {
        record = record.timestamp(timestamp);
    }
    if let Some(payload) = payload.value.as_deref() {
        record = record.payload(payload);
    }
    producer
        .send(record, timeout)
        .await
        .map(|_| ())
        .map_err(|(error, _)| kafkaError(error))
}
async fn nextResponse(mut pending: Pending) -> Option<(Result<Value, RpcException>, Pending)> {
    if pending.finished {
        return None;
    }
    let result = tokio::select! {
    biased;
    _=pending.closed.changed()=>Err(disconnected()),
    result=timeout_at(pending.deadline,pending.rx.recv())=>match result{
    Ok(Some(packet))=>packet,
    Ok(None)=>Err(RpcException::new("Kafka reply consumer stopped")),
    Err(_)=>Err(RpcException::new("Kafka operation timed out")),
    }
    };
    match result {
        Err(error) => {
            pending.finished = true;
            Some((Err(error), pending))
        }
        Ok(packet) => {
            pending.finished = packet.isDisposed;
            if let Some(error) = packet.err {
                return Some((Err(RpcException::new(error)), pending));
            }
            packet.response.map(|value| (Ok(value), pending))
        }
    }
}
async fn deadline<T>(
    time: Instant,
    task: impl Future<Output = Result<T, RpcException>>,
) -> Result<T, RpcException> {
    timeout_at(time, task)
        .await
        .map_err(|_| RpcException::new("Kafka operation timed out"))?
}
fn disconnected() -> RpcException {
    RpcException::new("Kafka connection closed")
}
