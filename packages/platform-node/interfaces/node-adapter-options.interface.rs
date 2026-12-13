use nest_core::adapters::HttpValue;
use std::{collections::BTreeMap, sync::Arc};

pub type TrustFunction = Arc<dyn Fn(&str, usize) -> bool + Send + Sync>;
pub type QuerystringParser = Arc<dyn Fn(&str) -> BTreeMap<String, HttpValue> + Send + Sync>;
#[derive(Default, Clone)]
pub enum NodeTrustProxy {
    #[default]
    Disabled,
    All,
    Numeric(usize),
    Addresses(Vec<String>),
    Function(TrustFunction),
}
impl From<&str> for NodeTrustProxy {
    fn from(text: &str) -> Self {
        Self::Addresses(text.split(',').map(|v| v.trim().to_owned()).collect())
    }
}
impl From<bool> for NodeTrustProxy {
    fn from(enabled: bool) -> Self {
        if enabled { Self::All } else { Self::Disabled }
    }
}
#[derive(Default, Clone)]
pub struct NodeAdapterOptions {
    pub trustProxy: NodeTrustProxy,
    pub querystringParser: Option<QuerystringParser>,
}
