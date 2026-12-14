use crate::{ClientKafka, ClientProxy, RpcException};
use rdkafka::{
    TopicPartitionList,
    consumer::{CommitMode, Consumer},
};
use std::{future::Future, sync::Arc};
pub trait ClientKafkaProxy: ClientProxy {
    fn subscribeToResponseOf(&self, pattern: serde_json::Value);
    fn commitOffsets(
        &self,
        offsets: TopicPartitionList,
    ) -> impl Future<Output = Result<(), RpcException>> + Send;
    fn producerHandle(&self) -> impl Future<Output = Option<crate::KafkaProducer>> + Send;
    fn consumerHandle(&self) -> impl Future<Output = Option<Arc<crate::KafkaConsumer>>> + Send;
}
impl ClientKafkaProxy for ClientKafka {
    fn subscribeToResponseOf(&self, pattern: serde_json::Value) {
        self.subscribeToResponseOf(pattern)
    }
    async fn consumerHandle(&self) -> Option<Arc<crate::KafkaConsumer>> {
        self.currentConsumer().await
    }
    async fn producerHandle(&self) -> Option<crate::KafkaProducer> {
        self.currentProducer().await
    }
    async fn commitOffsets(&self, offsets: TopicPartitionList) -> Result<(), RpcException> {
        if self.commitGroup(&offsets).await? {
            return Ok(());
        }
        let consumer = self
            .consumerHandle()
            .await
            .ok_or_else(|| RpcException::new("No consumer initialized"))?;
        tokio::task::spawn_blocking(move || consumer.commit(&offsets, CommitMode::Sync))
            .await
            .map_err(|_| RpcException::internal())?
            .map_err(crate::interfaces::kafka_options::kafkaError)
    }
}
