pub trait Deserializer<T> {
    type Output;
    fn deserialize(&self, input: T) -> Self::Output;
}
pub use Deserializer as ProducerDeserializer;
pub use Deserializer as ConsumerDeserializer;
