use crate::{InjectionToken, OptionalFactoryDependency};

pub enum Dependency {
    Token(InjectionToken),
    Group(Vec<Dependency>),
}
impl From<InjectionToken> for Dependency {
    fn from(token: InjectionToken) -> Self { Self::Token(token) }
}
impl<T: Into<Dependency>> From<Vec<T>> for Dependency {
    fn from(group: Vec<T>) -> Self {
        Self::Group(group.into_iter().map(Into::into).collect())
    }
}

pub fn flatten<T: Into<Dependency>>(tokens: impl IntoIterator<Item = T>) -> Vec<InjectionToken> {
    let mut stack: Vec<Dependency> = tokens.into_iter().map(Into::into).collect();
    stack.reverse();
    let mut result = Vec::new();
    while let Some(entry) = stack.pop() {
        match entry {
            Dependency::Token(token) => result.push(token),
            Dependency::Group(children) => stack.extend(children.into_iter().rev()),
        }
    }
    result
}

pub fn Dependencies<T: Into<Dependency>>(
    tokens: impl IntoIterator<Item = T>,
) -> Vec<OptionalFactoryDependency> {
    flatten(tokens)
        .into_iter()
        .map(OptionalFactoryDependency::required)
        .collect()
}
