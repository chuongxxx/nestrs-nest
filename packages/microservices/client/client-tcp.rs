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
    address: SocketAddr,
    options: ClientTcpOptions,
    connection: AsyncMutex<Option<Connection>>,
    nextId: AtomicU64,
}
#[derive(Clone)]
pub struct ClientTCP(Arc<ClientState>);
impl ClientTCP {
    pub fn new(address: SocketAddr, options: ClientTcpOptions) -> Self {
        Self(Arc::new(ClientState {
            address,
            options,
            connection: AsyncMutex::new(None),
            nextId: AtomicU64::new(1),
        }))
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
        let stream = tokio::time::timeout(
            self.0.options.connectTimeout,
            TcpStream::connect(self.0.address),
        )
        .await
        .map_err(|_| RpcException::new("TCP connect timed out"))?
        .map_err(|error| RpcException::new(error.to_string()))?;
        let (outbound, inbound) = mpsc::channel(self.0.options.packetQueue);
        let pending = Arc::new(Mutex::new(PendingRequests::default()));
        let options = self.0.options.socket.clone();
        let tasks = pending.clone();
        let task = tokio::spawn(async move {
            runConnection(stream, inbound, options, tasks).await;
        });
        let handle = ConnectionHandle { outbound, pending };
        *state = Some(Connection {
            handle: handle.clone(),
            task,
        });
        Ok(handle)
    }
}
impl ClientProxy for ClientTCP {
    fn connect(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move { self.connection().await.map(|_| ()) })
    }
    fn close(&self) -> ClientFuture<'_, ()> {
        Box::pin(async move {
            let mut state = self.0.connection.lock().await;
            if let Some(mut connection) = state.take() {
                connection.task.abort();
                let _ = (&mut connection.task).await;
            }
            Ok(())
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
) {
    let (reader, mut writer) = stream.into_split();
    let mut reader = JsonSocketReader::new(reader, options.clone());
    let reading = async {
        while let Ok(Some(raw)) = reader.readPacket::<Value>().await {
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
            let result = writePacket(&mut writer, &outbound.packet, &options)
                .await
                .map_err(|error| RpcException::new(error.to_string()));
            let failed = result.is_err();
            let _ = outbound.sent.send(result);
            if failed {
                break;
            }
        }
    };
    tokio::select! { _ = reading => {}, _ = writing => {} }
    closePending(&pending);
}
