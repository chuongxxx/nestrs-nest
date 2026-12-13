use nest_core::{AbstractHttpAdapter, HyperHttpAdapter, adapters::ResponseRef};
pub fn setTextContentType(res: &ResponseRef, fallback: &str) -> Result<(), String> {
    match HyperHttpAdapter.getHeader(res, "content-type").as_deref() {
        None => HyperHttpAdapter.setHeader(res, "content-type", fallback),
        Some([value]) => {
            let mut parts = value.split(';');
            let media = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
            if parts.any(|p| {
                p.split_once('=')
                    .is_some_and(|(k, _)| k.trim().eq_ignore_ascii_case("charset"))
            }) {
                return Ok(());
            }
            if media.starts_with("text/")
                || matches!(
                    media.as_str(),
                    "application/json" | "application/javascript" | "application/xml"
                )
                || media.ends_with("+json")
            {
                HyperHttpAdapter.setHeader(
                    res,
                    "content-type",
                    &format!("{value}; charset=utf-8"),
                )?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
