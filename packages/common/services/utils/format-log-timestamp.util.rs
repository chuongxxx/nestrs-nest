pub fn formatLogTimestamp() -> String {
    thread_local! {
        static CACHE: std::cell::RefCell<Option<(i64, String)>> = const { std::cell::RefCell::new(None) };
    }
    let now = chrono::Local::now();
    CACHE.with(|cell| {
        let mut cached = cell.borrow_mut();
        if let Some((second, text)) = cached.as_ref() && *second == now.timestamp() {
            return text.clone();
        }
        let text = now.format("%m/%d/%Y, %X").to_string();
        *cached = Some((now.timestamp(), text.clone()));
        text
    })
}
