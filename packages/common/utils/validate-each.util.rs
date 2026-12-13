use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidDecoratorItemException(pub String);
impl InvalidDecoratorItemException {
    pub fn new(decorator: &str, item: &str, context: &str) -> Self {
        Self(format!("Invalid {item} passed to {decorator}() decorator ({context})."))
    }
    pub fn what(&self) -> &str {
        &self.0
    }
}
impl fmt::Display for InvalidDecoratorItemException {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}
impl std::error::Error for InvalidDecoratorItemException {}

pub fn validateEach<T>(
    target: &str,
    values: &[T],
    decorator: &str,
    predicate: impl Fn(&T) -> bool,
) -> Result<(), InvalidDecoratorItemException> {
    validateEachItem(target, values, predicate, decorator, "item")
}
pub fn validateEachItem<T>(
    target: &str,
    values: &[T],
    predicate: impl Fn(&T) -> bool,
    decorator: &str,
    item: &str,
) -> Result<(), InvalidDecoratorItemException> {
    if target.is_empty() || values.iter().all(predicate) {
        Ok(())
    } else {
        Err(InvalidDecoratorItemException::new(decorator, item, target))
    }
}
