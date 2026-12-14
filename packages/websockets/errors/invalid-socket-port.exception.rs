#[derive(Debug)]
pub struct InvalidSocketPortException {
    pub port: String,
    pub gateway: String,
}
impl std::fmt::Display for InvalidSocketPortException {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Invalid port ({}) in gateway {}",
            self.port, self.gateway
        )
    }
}
impl std::error::Error for InvalidSocketPortException {}
