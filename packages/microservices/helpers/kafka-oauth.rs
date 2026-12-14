use crate::{KafkaOAuthProvider, KafkaOAuthToken, KafkaOptions, RpcException};
use rdkafka::{
    client::{ClientContext, OAuthToken},
    consumer::{ConsumerContext, StreamConsumer},
    producer::{DeliveryResult, FutureProducer, ProducerContext},
};
use std::{
    sync::{Arc, RwLock, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Default)]
pub struct KafkaClientContext {
    token: Option<Arc<TokenState>>,
}
pub type KafkaProducer = FutureProducer<KafkaClientContext>;
pub type KafkaConsumer = StreamConsumer<KafkaClientContext>;

struct TokenState {
    current: RwLock<KafkaOAuthToken>,
}

impl ClientContext for KafkaClientContext {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn generate_oauth_token(
        &self,
        _: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let token = self.access_token()?;
        // librdkafka checks refresh once per second and schedules reauthentication
        // separately. Ask it to refresh ahead of the actual JWT deadline.
        let remaining = token.expiresAtMs.saturating_sub(now_ms());
        let reserve = (remaining / 4).min(30_000);
        Ok(OAuthToken {
            token: token.value,
            principal_name: token.principalName,
            lifetime_ms: token.expiresAtMs - reserve,
        })
    }
}
impl ConsumerContext for KafkaClientContext {}
impl ProducerContext for KafkaClientContext {
    type DeliveryOpaque = ();
    fn delivery(&self, _: &DeliveryResult<'_>, _: ()) {}
}

impl KafkaClientContext {
    pub async fn fromOptions(options: &KafkaOptions) -> Result<Self, RpcException> {
        options.validate()?;
        let Some(provider) = options.oauthBearerProvider.clone() else {
            return Ok(Self::default());
        };
        let token = fetch(&provider, options.timeout).await?;
        let delay = refresh_delay(token.expiresAtMs);
        let state = Arc::new(TokenState {
            current: RwLock::new(token),
        });
        tokio::spawn(refresh(
            Arc::downgrade(&state),
            provider,
            options.timeout,
            delay,
        ));
        Ok(Self { token: Some(state) })
    }

    pub(crate) fn access_token(&self) -> std::io::Result<KafkaOAuthToken> {
        self.token
            .as_ref()
            .map(|state| state.current.read().unwrap().clone())
            .filter(|token| token.expiresAtMs > now_ms())
            .ok_or_else(|| std::io::Error::other("Kafka OAuth token is missing or expired"))
    }
}

async fn fetch(
    provider: &KafkaOAuthProvider,
    timeout: Duration,
) -> Result<KafkaOAuthToken, RpcException> {
    let token = tokio::time::timeout(timeout, provider())
        .await
        .map_err(|_| RpcException::new("Kafka OAuth token provider timed out"))?
        .map_err(|_| RpcException::new("Kafka OAuth token provider failed"))?;
    if token.expiresAtMs <= now_ms()
        || token.value.is_empty()
        || token.principalName.is_empty()
        || token
            .value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b' ')
        || token.principalName.contains('\0')
    {
        return Err(RpcException::new("Kafka OAuth token is invalid or expired"));
    }
    Ok(token)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn refresh_delay(expires: i64) -> Duration {
    let remaining = expires.saturating_sub(now_ms()).max(0) as u64;
    Duration::from_millis((remaining / 2).clamp(100, 30 * 60 * 1000))
}

async fn refresh(
    state: Weak<TokenState>,
    provider: KafkaOAuthProvider,
    timeout: Duration,
    mut delay: Duration,
) {
    loop {
        tokio::time::sleep(delay).await;
        if state.strong_count() == 0 {
            return;
        }
        let result = fetch(&provider, timeout).await;
        let Some(state) = state.upgrade() else { return };
        match result {
            Ok(token) => {
                delay = refresh_delay(token.expiresAtMs);
                *state.current.write().unwrap() = token;
            }
            Err(_) => delay = Duration::from_secs(1),
        }
    }
}
