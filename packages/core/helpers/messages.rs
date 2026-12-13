pub(crate) fn shortClassName(name: &str) -> &str {
    let name = name.split_once('<').map_or(name, |(base, _)| base);
    name.rsplit_once("::").map_or(name, |(_, short)| short)
}

pub fn MODULE_INIT_MESSAGE(module: &str) -> String {
    format!("{module} dependencies initialized")
}
pub fn ROUTE_MAPPED_MESSAGE(path: &str, method: impl std::fmt::Display) -> String {
    format!("Mapped {{{path}, {}}} route", method.to_string().to_ascii_uppercase())
}
fn versions(version: &[Option<String>]) -> String {
    version
        .iter()
        .map(|v| v.as_deref().unwrap_or("Neutral"))
        .collect::<Vec<_>>()
        .join(",")
}
pub fn VERSIONED_ROUTE_MAPPED_MESSAGE(
    path: &str,
    method: impl std::fmt::Display,
    version: &[Option<String>],
) -> String {
    format!(
        "Mapped {{{path}, {}}} (version: {}) route",
        method.to_string().to_ascii_uppercase(),
        versions(version)
    )
}
pub fn CONTROLLER_MAPPING_MESSAGE(name: &str, path: &str) -> String {
    format!("{name} {{{path}}}:")
}
pub fn VERSIONED_CONTROLLER_MAPPING_MESSAGE(
    name: &str,
    path: &str,
    version: &[Option<String>],
) -> String {
    format!("{name} {{{path}}} (version: {}):", versions(version))
}
pub fn INVALID_EXECUTION_CONTEXT(methodName: &str, currentContext: &str) -> String {
    format!(
        "Calling {methodName} is not allowed in this context. Your current execution context is \"{currentContext}\"."
    )
}
