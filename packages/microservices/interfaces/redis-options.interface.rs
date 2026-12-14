use std::time::Duration;

#[derive(Clone, Debug)]
pub struct RedisOptions {
    pub url: String,
    pub timeout: Duration,
    pub maxInFlight: usize,
    pub maxPayloadBytes: usize,
}
impl Default for RedisOptions {
    fn default() -> Self {
        Self {
            url: "redis://127.0.0.1:6379/".into(),
            timeout: Duration::from_secs(5),
            maxInFlight: 128,
            maxPayloadBytes: 1024 * 1024,
        }
    }
}
impl RedisOptions {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.timeout.is_zero()
            || self.maxInFlight == 0
            || self.maxInFlight > tokio::sync::Semaphore::MAX_PERMITS
            || self.maxPayloadBytes == 0
        {
            return Err("invalid Redis transport limits".into());
        }
        Ok(())
    }
}
pub(crate) fn replyChannel(channel: &str) -> String {
    format!("{channel}.reply")
}

/// Warning from a specific publisher or subscriber connection.
#[derive(Clone, Debug, PartialEq)]
pub struct RedisWarning {
    pub role: &'static str,
    pub data: Vec<redis::Value>,
}

pub(crate) type Subscription =
    std::pin::Pin<Box<dyn futures_util::Stream<Item = redis::Msg> + Send>>;

fn push_config(
    events: crate::events::DriverEvents,
    role: &'static str,
    messages: Option<tokio::sync::mpsc::UnboundedSender<redis::PushInfo>>,
) -> redis::AsyncConnectionConfig {
    let (warning_sender, mut warnings) = tokio::sync::mpsc::unbounded_channel::<redis::PushInfo>();
    tokio::spawn(async move {
        while let Some(push) = warnings.recv().await {
            let message = push
                .data
                .first()
                .and_then(|data| redis::from_redis_value::<String>(data).ok())
                .unwrap_or_default();
            events.emitPayload(
                "warning",
                RedisWarning {
                    role,
                    data: push.data,
                },
            );
            events.emitText("warning", &message);
        }
    });
    redis::AsyncConnectionConfig::new().set_push_sender(move |push: redis::PushInfo| {
        if matches!(&push.kind, redis::PushKind::Other(name) if name == "warning") {
            let _ = warning_sender.send(push);
        } else if let Some(messages) = &messages {
            let _ = messages.send(push);
        }
        Ok::<(), std::convert::Infallible>(())
    })
}

pub(crate) async fn publisher(
    client: &redis::Client,
    events: crate::events::DriverEvents,
) -> redis::RedisResult<redis::aio::MultiplexedConnection> {
    if client.get_connection_info().redis.protocol == redis::ProtocolVersion::RESP3 {
        client
            .get_multiplexed_async_connection_with_config(&push_config(events, "pub", None))
            .await
    } else {
        client.get_multiplexed_async_connection().await
    }
}

pub(crate) async fn subscriber(
    client: &redis::Client,
    events: crate::events::DriverEvents,
    channels: Vec<String>,
) -> redis::RedisResult<Subscription> {
    if client.get_connection_info().redis.protocol == redis::ProtocolVersion::RESP3 {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut connection = client
            .get_multiplexed_async_connection_with_config(&push_config(events, "sub", Some(sender)))
            .await?;
        if !channels.is_empty() {
            connection.subscribe(channels).await?;
        }
        return Ok(Box::pin(futures_util::stream::unfold(
            (connection, receiver),
            |(connection, mut receiver)| async move {
                while let Some(push) = receiver.recv().await {
                    if push.kind == redis::PushKind::Disconnection {
                        return None;
                    }
                    if let Some(message) = redis::Msg::from_push_info(push) {
                        return Some((message, (connection, receiver)));
                    }
                }
                None
            },
        )));
    }
    let mut connection = client.get_async_pubsub().await?;
    if !channels.is_empty() {
        connection.subscribe(channels).await?;
    }
    Ok(Box::pin(connection.into_on_message()))
}
