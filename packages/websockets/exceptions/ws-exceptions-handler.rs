use crate::{GatewayContext, GatewayReply, WsException, WsFilter};
#[derive(Default, Clone)]
pub struct WsExceptionsHandler {
    filters: std::sync::Arc<[WsFilter]>,
}
impl WsExceptionsHandler {
    pub fn setCustomFilters(&mut self, filters: Vec<WsFilter>) {
        self.filters = filters.into();
    }
    pub async fn invokeCustomFilters(
        &self,
        error: &WsException,
        context: GatewayContext,
    ) -> Result<bool, WsException> {
        let Some(selected) = self.filters.iter().find(|f| (f.matches)(error)) else {
            return Ok(false);
        };
        (selected.catch)(error.clone(), context).await?;
        Ok(true)
    }
    pub async fn handle(
        &self,
        error: WsException,
        context: GatewayContext,
    ) -> Result<GatewayReply, WsException> {
        if self.invokeCustomFilters(&error, context).await? {
            Ok(GatewayReply::None)
        } else {
            Err(error)
        }
    }
}
