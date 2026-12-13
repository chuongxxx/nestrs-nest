#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CookieSerializeOptions {
    pub path: Option<String>,
    pub domain: Option<String>,
    pub maxAge: Option<i64>,
    pub expires: Option<i64>,
    pub signed: bool,
    pub httpOnly: bool,
    pub secure: bool,
    pub partitioned: bool,
    pub priority: Option<String>,
    pub sameSite: Option<String>,
}
// expires: signed Unix seconds, replacing JS Date. Bound to representable HTTP date.
fn utc_date(seconds: i64) -> Result<String, String> {
    let days = seconds.div_euclid(86400);
    let time = seconds.rem_euclid(86400);
    if !(-719162..=2932896).contains(&days) {
        return Err("expires date outside year 1..9999".into());
    }
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    let weekday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][days.rem_euclid(7) as usize];
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][(m - 1) as usize];
    Ok(format!(
        "{weekday}, {d:02} {month} {year:04} {:02}:{:02}:{:02} GMT",
        time / 3600,
        time / 60 % 60,
        time % 60
    ))
}
fn encodeURIComponent(value: &str) -> String {
    let mut out = String::new();
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
pub fn serializeCookie(
    name: &str,
    value: &str,
    options: &CookieSerializeOptions,
) -> Result<String, String> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    {
        return Err(format!("Invalid cookie name: {}", serde_json::Value::from(name)));
    }
    let path = options.path.as_deref().unwrap_or("/");
    if path.bytes().any(|b| !(32..=126).contains(&b) || b == b';') {
        return Err(format!("Invalid path for cookie \"{name}\""));
    }
    let mut header = format!("{name}={}; Path={path}", encodeURIComponent(value));
    if let Some(domain) = &options.domain {
        let d = domain.strip_prefix('.').unwrap_or(domain);
        if d.split('.').any(|l| {
            l.is_empty()
                || l.len() > 63
                || l.starts_with('-')
                || l.ends_with('-')
                || !l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        }) {
            return Err(format!("Invalid domain for cookie \"{name}\""));
        }
        header.push_str(&format!("; Domain={domain}"));
    }
    if let Some(age) = options.maxAge {
        if !(-9007199254740991..=9007199254740991).contains(&age) {
            return Err(format!("Invalid maxAge for cookie \"{name}\": expected an integer number of seconds"));
        }
        header.push_str(&format!("; Max-Age={age}"));
    }
    if let Some(date) = options.expires {
        let date = utc_date(date).map_err(|_| format!("Invalid expires date for cookie \"{name}\""))?;
        header.push_str(&format!("; Expires={date}"));
    }
    if options.httpOnly {
        header.push_str("; HttpOnly");
    }
    if options.secure {
        header.push_str("; Secure");
    }
    if options.partitioned {
        if !options.secure {
            return Err(format!("Invalid options for cookie \"{name}\": \"partitioned\" requires \"secure: true\""));
        }
        header.push_str("; Partitioned");
    }
    if let Some(priority) = &options.priority {
        let value = match priority.to_ascii_lowercase().as_str() {
            "low" => "Low",
            "medium" => "Medium",
            "high" => "High",
            _ => return Err(format!("Invalid priority for cookie \"{name}\"")),
        };
        header.push_str(&format!("; Priority={value}"));
    }
    if let Some(site) = &options.sameSite {
        let value = match site.to_ascii_lowercase().as_str() {
            "strict" => "Strict",
            "lax" => "Lax",
            "none" if options.secure => "None",
            "none" => return Err(format!("Invalid options for cookie \"{name}\": \"sameSite: 'none'\" requires \"secure: true\"")),
            _ => return Err(format!("Invalid sameSite for cookie \"{name}\"")),
        };
        header.push_str(&format!("; SameSite={value}"));
    }
    Ok(header)
}
