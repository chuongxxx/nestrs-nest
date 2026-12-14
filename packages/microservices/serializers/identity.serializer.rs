use crate::interfaces::serializer::Serializer;
#[derive(Default, Clone, Copy)]
pub struct IdentitySerializer;
impl<T> Serializer<T> for IdentitySerializer {
    type Output = T;
    fn serialize(&self, input: T) -> T {
        input
    }
}
