use super::{ClientProxy, ResponseStream, client_proxy::ClientFuture};
use crate::{
    JsonSocketOptions, PacketMetadata, ReadPacket, RpcException, WritePacket,
    helpers::json_socket::{JsonSocketReader, writePacket},
};
use serde_json::Value;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};

#[derive(Clone, Debug)]
pub struct ClientTcpOptions {
    pub connectTimeout: Duration,
    pub requestTimeout: Duration,
    pub pendingLimit: usize,
    pub packetQueue: usize,
    pub socket: JsonSocketOptions,
}
impl Default for ClientTcpOptions {
    fn default() -> Self {
        Self {
            connectTimeout: Duration::from_secs(5),
            requestTimeout: Duration::from_secs(30),
            pendingLimit: 256,
            packetQueue: 32,
            socket: JsonSocketOptions::default(),
        }
    }
}
#[derive(Default)]
struct PendingRequests {
    closed: bool,
    responses: HashMap<String, (mpsc::Sender<WritePacket>, Instant)>,
}
type Pending = Arc<Mutex<PendingRequests>>;
struct Outbound {
    packet: ReadPacket,
    sent: oneshot::Sender<Result<(), RpcException>>,
}
#[derive(Clone)]
struct ConnectionHandle {
    outbound: mpsc::Sender<Outbound>,
    pending: Pending,
}
struct Connection {
    handle: ConnectionHandle,
    task: JoinHandle<()>,
}
impl Drop for Connection {
    fn drop(&mut self) {
        closePending(&self.handle.pending);
        self.task.abort();
    }
}
struct ClientState {
    events: crate::events::DriverEvents,
    address: SocketAddr,
    hostname: Option<String>,
    options: ClientTcpOptions,
    connection: AsyncMutex<Option<Connection>>,
    nextId: AtomicU64,
}
#[derive(Clone)]
pub struct ClientTCP(Arc<ClientState>);
impl ClientTCP {
    pub fn new(address: SocketAddr, options: ClientTcpOptions) -> Self {
        Self(Arc::new(ClientState {
            events: Default::default(),
            address,
            hostname: None,
            options,
            connection: AsyncMutex::new(None),
            nextId: AtomicU64::new(1),
        }))
    }

    pub fn fromHost(host: impl Into<String>, port: u16, options: ClientTcpOptions) -> Self {
        let host = host.into();
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            return Self::new(SocketAddr::new(ip, port), options);
        }
        Self(Arc::new(ClientState {
            hostname: Some(host),
            address: ([0, 0, 0, 0], port).into(),
            options,
            events: Default::default(),
            connection: AsyncMutex::new(None),
            nextId: AtomicU64::new(1),
        }))
    }
    async fn open(&self) -> std::io::Result<TcpStream> {
        let Some(host) = self.0.hostname.as_ref() else {
            return TcpStream::connect(self.0.address).await;
        };
        let resolved = tokio::net::lookup_host((host.as_str(), self.0.address.port())).await;
        let mut addresses = Vec::new();
        let events = &self.0.events;
        match resolved {
            Ok(values) => {
                for addr in values {
                    events.emitPayload(
                        "lookup",
                        crate::events::TcpLookup {
                            error: None,
                            address: Some(addr.ip()),
                            family: Some(if addr.is_ipv4() { 4 } else { 6 }),
                            host: host.clone(),
                        },
                    );
                    events.emitText("lookup", &addr.ip().to_string());
                    addresses.push(addr)
                }
            }
            Err(err) => {
                events.emitPayload(
                    "lookup",
                    crate::events::TcpLookup {
                        error: Some(err.to_string()),
                        address: None,
                        family: None,
                        host: host.clone(),
                    },
                );
                events.emitText("lookup", &err.to_string());
                return Err(err);
            }
        }
        TcpStream::connect(addresses.as_slice()).await
    }
    async fn connection(&self) -> Result<ConnectionHandle, RpcException> {
        let mut state = self.0.connection.lock().await;
        if let Some(connection) = state
            .as_ref()
            .filter(|active| !active.task.is_finished() && !active.handle.outbound.is_closed())
        {
            return Ok(connection.handle.clone());
        }
        if self.0.options.pendingLimit == 0
            || self.0.options.packetQueue == 0
            || self.0.options.socket.maxBufferSize == 0
        {
            return Err(RpcException::new(
                "TCP pending, queue and packet limits must be positive",
            ));
        }
        let stream = tokio::time::timeout(self.0.options.connectTimeout, self.open())
            .await
            .map_err(|_| RpcException::new("TCP connect timed out"))?
            .map_err(|error| RpcException::new(error.to_string()))?;
        let (outbound, inbound) = mpsc::channel(self.0.options.packetQueue);
        let pending = Arc::new(Mutex::new(PendingRequests::default()));
        let options = self.0.options.socket.clone();
        let tasks = pending.clone();
        let events = self.0.events.clone();
        let task = tokio::spawn(async move {
            runConnection(stream, inbound, options, tasks, events.clone()).await;
            events.disconnected();
            events.emit("close", "close");
        });
        let handle = ConnectionHandle { outbound, pending };
        *state = Some(Connection {
            handle: handle.clone(),
            task,
        });
        drop(state);
        self.0.events.connected();
        Ok(handle)
    }
}
impl ClientProxy for ClientTCP {
    fn events(&self) -> Option<&crate::events::DriverEvents> {
        Some(&self.0.events)
    }
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> =
                (Box::pin(async move { self.connection().await.map(|_| ()) })).await;
            match &result {
                Ok(()) => {
                    self.0.events.connected();
                }
                Err(err) => self.0.events.failure(err),
            }
            result
        })
    }
    fn close(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let result: Result<(), RpcException> = (Box::pin(async move {
                let mut state = self.0.connection.lock().await;
                if let Some(mut connection) = state.take() {
                    connection.task.abort();
                    let _ = (&mut connection.task).await;
                }
                Ok(())
            }))
            .await;
            match &result {
                Ok(()) => {
                    if self.0.events.status() != Some("disconnected") {
                        self.0.events.disconnected();
                        self.0.events.emit("close", "close");
                    }
                }
                Err(err) => self.0.events.failure(err),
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
            let connection = self.connection().await?;
            let id = self
                .0
                .nextId
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .map_err(|_| RpcException::new("TCP request IDs exhausted"))?
                .to_string();
            let deadline = Instant::now() + self.0.options.requestTimeout;
            let (sender, receiver) = mpsc::channel(self.0.options.packetQueue);
            {
                let mut pending = connection.pending.lock().unwrap();
                if pending.closed {
                    return Err(RpcException::new("TCP connection is closed"));
                }
                if pending.responses.len() >= self.0.options.pendingLimit {
                    return Err(RpcException::new("TCP pending request limit reached"));
                }
                pending.responses.insert(id.clone(), (sender, deadline));
            }
            let registration = RequestRegistration {
                id: id.clone(),
                pending: connection.pending.clone(),
            };
            publish(
                &connection,
                ReadPacket {
                    pattern,
                    data,
                    metadata,
                    id: Some(id),
                },
                deadline,
            )
            .await?;
            let response = ResponseState {
                registration,
                receiver,
                deadline,
                disposed: false,
            };
            Ok(
                Box::pin(futures_util::stream::try_unfold(response, nextResponse))
                    as ResponseStream,
            )
        })
    }
    fn emit(&self, pattern: Value, data: Value, metadata: PacketMetadata) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let connection = self.connection().await?;
            publish(
                &connection,
                ReadPacket {
                    pattern,
                    data,
                    metadata,
                    id: None,
                },
                Instant::now() + self.0.options.requestTimeout,
            )
            .await
        })
    }
}

async fn publish(
    connection: &ConnectionHandle,
    packet: ReadPacket,
    deadline: Instant,
) -> Result<(), RpcException> {
    let (sent, completed) = oneshot::channel();
    tokio::time::timeout_at(deadline, async {
        connection
            .outbound
            .send(Outbound { packet, sent })
            .await
            .map_err(|_| RpcException::new("TCP connection is closed"))?;
        completed
            .await
            .map_err(|_| RpcException::new("TCP connection closed before send completed"))?
    })
    .await
    .map_err(|_| RpcException::new("TCP send timed out"))?
}

struct RequestRegistration {
    id: String,
    pending: Pending,
}
impl Drop for RequestRegistration {
    fn drop(&mut self) {
        self.pending.lock().unwrap().responses.remove(&self.id);
    }
}
struct ResponseState {
    registration: RequestRegistration,
    receiver: mpsc::Receiver<WritePacket>,
    deadline: Instant,
    disposed: bool,
}
async fn nextResponse(
    mut state: ResponseState,
) -> Result<Option<(Value, ResponseState)>, RpcException> {
    while !state.disposed {
        let packet = tokio::time::timeout_at(state.deadline, state.receiver.recv())
            .await
            .map_err(|_| {
                RpcException::new(format!("RPC request {} timed out", state.registration.id))
            })?
            .ok_or_else(|| RpcException::new("TCP response ended before completion"))?;
        if let Some(error) = packet.err {
            return Err(RpcException::new(error));
        }
        state.disposed = packet.isDisposed;
        if let Some(response) = packet.response {
            return Ok(Some((response, state)));
        }
    }
    Ok(None)
}

fn closePending(pending: &Pending) {
    let mut pending = pending.lock().unwrap();
    pending.closed = true;
    pending.responses.clear();
}
async fn runConnection(
    stream: TcpStream,
    mut inbound: mpsc::Receiver<Outbound>,
    options: JsonSocketOptions,
    pending: Pending,
    events: crate::events::DriverEvents,
) {
    let (reader, mut writer) = stream.into_split();
    let mut reader = JsonSocketReader::new(reader, options.clone());
    let reading = async {
        loop {
            let raw = match reader.readPacket::<Value>().await {
                Ok(Some(raw)) => raw,
                Ok(None) => {
                    events.emit("end", "end");
                    break;
                }
                Err(err) => {
                    if err.kind() == std::io::ErrorKind::TimedOut {
                        events.emit("timeout", "timeout");
                    }
                    events.emit("error", &err.to_string());
                    break;
                }
            };
            let envelope = crate::IncomingResponseDeserializer::deserialize(raw);
            let Ok(packet) = serde_json::from_value::<WritePacket>(envelope) else {
                continue;
            };
            // Pause socket reads while the consumer is behind. Never hold the
            // registry mutex across await. Cancellation drops the receiver.
            let target = pending.lock().unwrap().responses.get(&packet.id).cloned();
            if let Some((sender, deadline)) = target {
                let id = packet.id.clone();
                let complete = packet.isDisposed || packet.err.is_some();
                let sent = tokio::time::timeout_at(deadline, sender.send(packet)).await;
                if complete || !matches!(sent, Ok(Ok(()))) {
                    pending.lock().unwrap().responses.remove(&id);
                }
            }
        }
    };
    let writing = async {
        while let Some(outbound) = inbound.recv().await {
            let result = writeWithDrain(&mut writer, &outbound.packet, &options, &events)
                .await
                .map_err(|error| RpcException::new(error.to_string()));
            let failed = result.is_err();
            if let Err(err) = &result {
                events.emit("error", &err.to_string());
            }
            let _ = outbound.sent.send(result);
            if failed {
                break;
            }
        }
    };
    tokio::select! { _ = reading => {}, _ = writing => {} }
    closePending(&pending);
}

// Only signal drain after an actual blocked socket write has resumed.
async fn writeWithDrain<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    packet: &ReadPacket,
    options: &JsonSocketOptions,
    events: &crate::events::DriverEvents,
) -> std::io::Result<()> {
    use std::future::Future;
    let mut blocked = false;
    let send = writePacket(writer, packet, options);
    tokio::pin!(send);
    let result = std::future::poll_fn(|cx| {
        let outcome = send.as_mut().poll(cx);
        if outcome.is_pending() {
            blocked = true
        }
        outcome
    })
    .await;
    if blocked && result.is_ok() {
        events.emit("drain", "drain")
    }
    result
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn only_backpressured_writes_emit_drain() {
        let events = crate::events::DriverEvents::default();
        let count = Arc::new(AtomicU64::new(0));
        let calls = count.clone();
        events.on(
            "drain",
            Arc::new(move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
            }),
        );
        let packet = ReadPacket {
            pattern: "name".into(),
            id: None,
            data: "payload".into(),
            metadata: Default::default(),
        };
        let options = JsonSocketOptions::default();
        writeWithDrain(&mut Vec::new(), &packet, &options, &events)
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let (mut tx, mut rx) = tokio::io::duplex(2);
        let reader = tokio::spawn(async move {
            tokio::io::copy(&mut rx, &mut tokio::io::sink())
                .await
                .unwrap()
        });
        writeWithDrain(&mut tx, &packet, &options, &events)
            .await
            .unwrap();
        drop(tx);
        assert!(reader.await.unwrap() > 2);
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}
