use crate::interfaces::streams::Namespace;
pub struct ServerAndEventStreamsFactory;
impl ServerAndEventStreamsFactory {
    pub(crate) fn create() -> Namespace {
        Namespace::default()
    }
}
