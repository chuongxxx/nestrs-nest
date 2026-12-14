use crate::ClientProxy;
use std::{ops::Deref, sync::Arc};
/// A sized DI value for an erased transport. Consumers use #[Inject("NAME")] Arc<Client>.
#[derive(Clone)]
pub struct Client(pub Arc<dyn ClientProxy>);
impl Deref for Client {
    type Target = dyn ClientProxy;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}
