pub struct LegacyRouteConverter;
impl LegacyRouteConverter {
    pub fn tryConvert(route: &str, logs: bool) -> String {
        Self::tryConvertWithWarning(route, logs, |route, converted| {
            Self::printWarning(route, Some(converted));
        })
    }
    pub(crate) fn tryConvertWithWarning(
        route: &str,
        logs: bool,
        warn: impl FnOnce(&str, &str),
    ) -> String {
        let leading = if route.starts_with('/') {
            route.to_string()
        } else {
            format!("/{route}")
        };
        let normal = if route.ends_with('/') {
            leading
        } else {
            format!("{leading}/")
        };
        let converted = if normal.ends_with("/(.*)/") {
            route.replacen("(.*)", "{*path}", 1)
        } else if normal.ends_with("/*/") {
            route.replacen('*', "{*path}", 1)
        } else if normal.ends_with("/+/") {
            route.replacen("/+", "/*path", 1)
        } else if normal.contains("/*/") {
            let mut out = String::new();
            let mut start = 0;
            let mut offset = 0;
            for (i, _) in route.match_indices("/*") {
                if route.as_bytes().get(i + 2) == Some(&b'/') {
                    offset += route[start..i].encode_utf16().count();
                    out.push_str(&route[start..i]);
                    out.push_str(&format!("/*path{offset}"));
                    start = i + 2;
                    offset += 2;
                }
            }
            out.push_str(&route[start..]);
            out
        } else {
            return route.to_owned();
        };
        if logs && normal != "/*/" && normal != "/(.*)/" {
            warn(route, &converted)
        }
        converted
    }
    pub fn printError(route: &str) {
        nest_common::Logger::new("LegacyRouteConverter").error(Self::unsupportedPathMessage(route));
    }
    pub fn printWarning(route: &str, converted: Option<&str>) {
        nest_common::Logger::new("LegacyRouteConverter")
            .warn(Self::warningMessage(route, converted));
    }
    pub(crate) fn unsupportedPathMessage(route: &str) -> String {
        format!(
            r#"Unsupported route path: "{route}". In previous versions, the symbols ?, *, and + were used to denote optional or repeating path parameters. The latest version of "path-to-regexp" now requires the use of named parameters. For example, instead of using a route like /users/* to capture all routes starting with "/users", you should use /users/{{*path}}. The braces keep the wildcard optional, so it covers the same paths as /users/* did, while /users/*path is narrower and requires at least one extra segment. For more details, refer to the migration guide."#
        )
    }
    pub(crate) fn warningMessage(route: &str, converted: Option<&str>) -> String {
        let mut message = Self::unsupportedPathMessage(route);
        message.push_str(" Attempting to auto-convert");
        if let Some(converted) = converted.filter(|c| !c.is_empty()) {
            message.push_str(&format!(r#" to "{converted}""#));
        }
        message.push_str("...");
        message
    }
}
