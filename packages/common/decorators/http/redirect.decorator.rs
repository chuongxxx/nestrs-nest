use crate::HttpRedirectResponse;

pub fn Redirect(url: impl Into<String>, statusCode: Option<u16>) -> HttpRedirectResponse {
    HttpRedirectResponse { url: url.into(), statusCode }
}
