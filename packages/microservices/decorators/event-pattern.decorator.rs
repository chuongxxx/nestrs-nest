pub fn EventPattern(
    pattern: impl Into<serde_json::Value>,
    transport: Option<crate::Transport>,
) -> crate::MicroserviceEntrypointMetadata {
    let mut descriptor = crate::MessagePattern(pattern, transport);
    descriptor.handler = crate::PatternHandler::EVENT;
    descriptor
}
