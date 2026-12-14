use crate::interfaces::deserializer::Deserializer;
#[derive(Default, Clone, Copy)]
pub struct IdentityDeserializer;
impl<T> Deserializer<T> for IdentityDeserializer {
    type Output = T;
    fn deserialize(&self, input: T) -> T {
        input
    }
}
