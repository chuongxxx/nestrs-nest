use super::{CookiesOptions, NestApplicationContextOptions};
#[derive(Clone, Default)]
pub enum CorsSetting {
    #[default]
    Disabled,
    Enabled,
    Options(crate::CorsOptions),
    Delegate(crate::CorsOptionsDelegate),
}
impl From<bool> for CorsSetting {
    fn from(enabled: bool) -> Self {
        if enabled { Self::Enabled } else { Self::Disabled }
    }
}
impl From<crate::CorsOptions> for CorsSetting {
    fn from(options: crate::CorsOptions) -> Self { Self::Options(options) }
}
impl From<crate::CorsOptionsDelegate> for CorsSetting {
    fn from(delegate: crate::CorsOptionsDelegate) -> Self { Self::Delegate(delegate) }
}
#[derive(Clone)]
pub struct NestApplicationOptions {
    pub context: NestApplicationContextOptions,
    pub cookies: Option<CookiesOptions>,
    pub cors: CorsSetting,
    pub bodyParser: bool,
    pub rawBody: bool,
    pub routeConflictPolicy: Option<crate::RouteConflictPolicy>,
    pub routeResolutionStrategy: Option<crate::RouteResolutionStrategy>,
}
impl Default for NestApplicationOptions {
    fn default() -> Self {
        Self {
            context: Default::default(),
            cookies: None,
            cors: CorsSetting::Disabled,
            bodyParser: true,
            rawBody: false,
            routeConflictPolicy: None,
            routeResolutionStrategy: None,
        }
    }
}
