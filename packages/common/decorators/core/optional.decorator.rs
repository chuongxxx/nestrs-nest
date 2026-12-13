use crate::OptionalFactoryDependency;

pub fn Optional(mut dependency: OptionalFactoryDependency) -> OptionalFactoryDependency {
    dependency.optional = true;
    dependency
}
