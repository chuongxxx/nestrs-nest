use crate::AbstractWsAdapter;
use nest_core::NestApplicationContext;
pub struct SocketModule;
impl SocketModule {
    pub fn register(
        adapter: &impl AbstractWsAdapter,
        app: &NestApplicationContext,
    ) -> Result<(), String> {
        adapter.controller().discover(app)
    }
    pub fn initialize(
        adapter: &impl AbstractWsAdapter,
        mounted: Result<(), String>,
    ) -> nest_core::adapters::StreamFuture {
        let controller = adapter.controller().clone();
        Box::pin(async move {
            mounted?;
            controller.afterInit().await
        })
    }
    pub async fn close(adapter: &impl AbstractWsAdapter) -> Result<(), String> {
        adapter.close().await
    }
}
