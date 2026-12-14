pub trait Serializer<T> {
    type Output;
    fn serialize(&self, input: T) -> Self::Output;
}
pub use Serializer as ProducerSerializer;
pub use Serializer as ConsumerSerializer;
