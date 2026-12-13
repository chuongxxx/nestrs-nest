pub fn isColorAllowed() -> bool {
    std::env::var_os("NO_COLOR").is_none_or(|value| value.is_empty())
}
pub fn colorIfAllowed(text: &str, code: u8) -> String {
    if isColorAllowed() {
        let reset = if code == 1 { 0 } else { 39 };
        format!("\x1b[{code}m{text}\x1b[{reset}m")
    } else {
        text.to_owned()
    }
}
pub fn yellow(text: &str) -> String {
    if isColorAllowed() {
        format!("\x1b[38;5;3m{text}\x1b[39m")
    } else {
        text.to_owned()
    }
}
