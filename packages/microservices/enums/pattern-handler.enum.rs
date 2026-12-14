#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatternHandler {
    MESSAGE = 1,
    EVENT = 2,
}
