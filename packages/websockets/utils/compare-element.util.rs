use std::sync::Arc;
pub fn compareElementAt<T: ?Sized>(prev: &[Arc<T>], curr: &[Arc<T>], index: usize) -> bool {
    match (prev.get(index), curr.get(index)) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}
