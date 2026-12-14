use crate::{Gateway, interfaces::streams::Namespace};
use std::{collections::BTreeMap, sync::RwLock};
#[derive(Default)]
pub struct SocketsContainer {
    pub(crate) dedicated: RwLock<Vec<Gateway>>,
    manual: RwLock<BTreeMap<String, Namespace>>,
    pub(crate) active: RwLock<BTreeMap<String, Namespace>>,
}
impl SocketsContainer {
    pub fn register(&self, gateway: Gateway) -> Result<(), String> {
        if gateway.port != 0 {
            if !gateway.namespace.starts_with('/') {
                return Err("gateway namespace must start with /".into());
            }
            self.dedicated.write().unwrap().push(gateway);
            return Ok(());
        }
        let mut manual = self.manual.write().unwrap();
        let mut active = self.active.write().unwrap();
        let mut next = manual.clone();
        Self::merge(&mut next, gateway.clone())?;
        Self::merge(&mut active, gateway)?;
        *manual = next;
        Ok(())
    }
    pub fn bind(&self, gateways: Vec<Gateway>) -> Result<(), String> {
        let manual = self.manual.read().unwrap();
        let mut next = manual.clone();
        for gateway in gateways {
            Self::merge(&mut next, gateway)?;
        }
        *self.active.write().unwrap() = next;
        Ok(())
    }
    fn merge(namespaces: &mut BTreeMap<String, Namespace>, gateway: Gateway) -> Result<(), String> {
        if !gateway.namespace.starts_with('/') {
            return Err("gateway namespace must start with /".into());
        }
        if gateway.port != 0 {
            return Err(format!(
                "Port {} requires a dedicated listener. The selected adapter shares the application listener",
                gateway.port
            ));
        }
        let namespace = namespaces.entry(gateway.namespace.clone()).or_insert_with(
            crate::server_and_event_streams_factory::ServerAndEventStreamsFactory::create,
        );
        if let Some(duplicate) = gateway
            .handlers
            .keys()
            .find(|event| namespace.messages.contains_key(*event))
        {
            return Err(format!(
                "duplicate WebSocket handler {} for {duplicate}",
                gateway.namespace
            ));
        }
        namespace.messages.extend(gateway.handlers);
        namespace.init.extend(gateway.init);
        namespace.connection.extend(gateway.connection);
        namespace.disconnect.extend(gateway.disconnect);
        Ok(())
    }
}
