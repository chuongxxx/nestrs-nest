use super::MiddlewareConfigProxy;
pub trait MiddlewareConsumer {
    type Entry;
    type Config<'a>: MiddlewareConfigProxy<Result = &'a mut Self>
    where
        Self: 'a;
    fn apply(&mut self, middleware: impl IntoIterator<Item = Self::Entry>) -> Self::Config<'_>;
}
