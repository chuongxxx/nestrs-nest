use crate::contracts::route_info::IntoRoutes;
pub trait MiddlewareConfigProxy: Sized {
    type Result;
    fn exclude(self, routes: impl IntoRoutes) -> Self;
    fn forRoutes(self, routes: impl IntoRoutes) -> Result<Self::Result, String>;
}
