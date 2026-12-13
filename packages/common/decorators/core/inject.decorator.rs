use crate::{InjectionToken, OptionalFactoryDependency};

pub fn Inject(token: impl Into<InjectionToken>) -> OptionalFactoryDependency {
    OptionalFactoryDependency::required(token.into())
}
