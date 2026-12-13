use super::request_mapping::{RequestMapping, RequestMappingMetadata};

pub struct SseMetadata {
    pub route: RequestMappingMetadata,
    pub maxPendingDataLength: Option<usize>,
}

pub fn Sse(path: Vec<String>, maxPendingDataLength: Option<usize>) -> SseMetadata {
    SseWithMethod(path, None, maxPendingDataLength)
}

pub fn SseWithMethod(path: Vec<String>, method: Option<&str>, maxPendingDataLength: Option<usize>) -> SseMetadata {
    SseMetadata { route: RequestMapping(path, method), maxPendingDataLength }
}
