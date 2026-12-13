#[path = "capturing-logger.service.rs"]
pub mod capturing_logger;
#[path = "testing-logger.service.rs"]
pub mod testing_logger;
pub use capturing_logger::*;
pub use testing_logger::TestingLogger;
