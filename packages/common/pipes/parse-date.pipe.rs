use super::{
    PipeOptions,
    native_pipe::{NativePipe, TransformFuture, asHttpValue, native_pipe},
};
use crate::{HttpError, HttpValue, Instance, contracts::pipe::PipeArgumentMetadata};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use std::sync::Arc;
const INVALID_DATE: &str = "Validation failed (invalid date format)";

#[derive(Clone, Default)]
pub struct ParseDatePipeOptions {
    pub default: Option<Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>>,
    pub pipe: PipeOptions,
}

#[derive(Clone, Default)]
pub struct ParseDatePipe {
    options: ParseDatePipeOptions,
}
impl ParseDatePipe {
    pub fn new(options: ParseDatePipeOptions) -> Self {
        Self { options }
    }
    pub fn transform(&self, value: &HttpValue) -> Result<Option<DateTime<Utc>>, HttpError> {
        match value {
            HttpValue::Null => {
                if let Some(default) = &self.options.default {
                    return Ok(Some(default()));
                }
                if self.options.pipe.optional {
                    return Ok(None);
                }
                Err(self
                    .options
                    .pipe
                    .error("Validation failed (no Date provided)"))
            }
            HttpValue::String(text) if text.is_empty() => Err(self
                .options
                .pipe
                .error("Validation failed (no Date provided)")),
            HttpValue::String(text) => parseDate(text)
                .map(Some)
                .ok_or_else(|| self.options.pipe.error(INVALID_DATE)),
            HttpValue::Number(_) | HttpValue::Integer(_) | HttpValue::Unsigned(_) => {
                super::parse_float_pipe::parseFinite(value)
                    .and_then(|value| DateTime::from_timestamp_millis(value as i64))
                    .map(Some)
                    .ok_or_else(|| self.options.pipe.error(INVALID_DATE))
            }
            _ => Err(self.options.pipe.error(INVALID_DATE)),
        }
    }
}
impl NativePipe for ParseDatePipe {
    fn run(self: Arc<Self>, value: Instance, _: PipeArgumentMetadata) -> TransformFuture {
        Box::pin(async move {
            if value.is::<DateTime<Utc>>() {
                return Ok(value);
            }
            let input = asHttpValue(&value).ok_or_else(|| self.options.pipe.error(INVALID_DATE))?;
            match self.transform(&input)? {
                Some(date) => Ok(Arc::new(date) as Instance),
                None => Ok(value),
            }
        })
    }
}
native_pipe!(ParseDatePipe);

fn parseDate(value: &str) -> Option<DateTime<Utc>> {
    let value = value.trim_matches(super::validation_pipe::isJsWhitespace);
    if value
        .as_bytes()
        .get(10)
        .is_some_and(|c| matches!(c, b'T' | b't'))
        && value.as_bytes().get(4) == Some(&b'-')
        && value.as_bytes().get(7) == Some(&b'-')
    {
        return iso_date_time(value);
    }
    if let Ok(date) =
        DateTime::parse_from_rfc3339(value).or_else(|_| DateTime::parse_from_rfc2822(value))
    {
        return Some(date.to_utc());
    }
    // ECMAScript treats ISO date-only values as UTC, but dates with no
    // explicit timezone and a clock, and legacy calendar strings, as local.
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(date) = NaiveDateTime::parse_from_str(value, format) {
            return localDate(date);
        }
    }
    if matches!(value.len(), 4 | 7 | 10)
        && value.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
    {
        let mut parts = value.split('-');
        let date = NaiveDate::from_ymd_opt(
            parts.next()?.parse().ok()?,
            parts.next().unwrap_or("1").parse().ok()?,
            parts.next().unwrap_or("1").parse().ok()?,
        )?;
        return Some(date.and_hms_opt(0, 0, 0)?.and_utc());
    }
    legacyDate(value)
}

// Validate the calendar before rolling midnight into the following day.
// UTC offsets apply to the local calendar value, not to the rolled UTC day.
fn iso_date_time(value: &str) -> Option<DateTime<Utc>> {
    if !value.is_ascii() {
        return None;
    }
    let mut day = NaiveDate::parse_from_str(&value[..10], "%Y-%m-%d").ok()?;
    let time = &value[11..];
    let (time, zone) = time.split_at(time.find(['Z', 'z', '+', '-']).unwrap_or(time.len()));
    let (time, fraction) = match time.split_once('.') {
        Some((t, f)) if t.len() == 8 && !f.is_empty() && f.bytes().all(|c| c.is_ascii_digit()) => {
            (t, f)
        }
        Some(_) => return None,
        None => (time, ""),
    };
    if !matches!(time.len(), 5 | 8)
        || !time.bytes().enumerate().all(|(i, c)| {
            if i == 2 || i == 5 {
                c == b':'
            } else {
                c.is_ascii_digit()
            }
        })
    {
        return None;
    }
    let mut hour: u32 = time[..2].parse().ok()?;
    let minutes = time[3..5].parse().ok()?;
    let seconds = time.get(6..).unwrap_or("00").parse().ok()?;
    let millis = fraction
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(3)
        .fold(0u32, |acc, b| acc * 10 + u32::from(b - b'0'));
    if hour == 24 && minutes == 0 && seconds == 0 && millis == 0 {
        day = day.succ_opt()?;
        hour = 0;
    }
    let local = day.and_hms_milli_opt(hour, minutes, seconds, millis)?;
    match zone {
        "" => localDate(local),
        "z" | "Z" => Some(local.and_utc()),
        _ => {
            let sign = match zone.as_bytes()[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            if zone.len() != 5 && !(zone.len() == 6 && zone.as_bytes()[3] == b':') {
                return None;
            }
            let hours = zone[1..3].parse::<i32>().ok()?;
            let minutes = zone[zone.len() - 2..].parse::<i32>().ok()?;
            if hours > 23
                || minutes > 59
                || !zone[1..3]
                    .bytes()
                    .chain(zone[zone.len() - 2..].bytes())
                    .all(|c| c.is_ascii_digit())
            {
                return None;
            }
            let offset = chrono::FixedOffset::east_opt(sign * (hours * 3600 + minutes * 60))?;
            local
                .and_local_timezone(offset)
                .single()
                .map(|d| d.to_utc())
        }
    }
}

fn localDate(date: NaiveDateTime) -> Option<DateTime<Utc>> {
    use chrono::TimeZone;
    chrono::Local
        .from_local_datetime(&date)
        .earliest()
        .map(|v| v.to_utc())
}

fn legacyDate(value: &str) -> Option<DateTime<Utc>> {
    let lower = value.to_ascii_lowercase();
    let mut parts: Vec<_> = lower.split_whitespace().collect();
    if matches!(
        parts.first()?.get(..3),
        Some("sun" | "mon" | "tue" | "wed" | "thu" | "fri" | "sat")
    ) {
        parts.remove(0);
    }
    let zone = if parts.last()?.starts_with("gmt") || parts.last() == Some(&"utc") {
        let suffix = &parts.pop()?[3..];
        Some(if suffix.is_empty() {
            chrono::FixedOffset::east_opt(0)?
        } else {
            suffix.parse().ok()?
        })
    } else {
        None
    };
    let mut clock = chrono::NaiveTime::from_hms_opt(0, 0, 0)?;
    if let Some(index) = parts.iter().position(|word| word.contains(':')) {
        let time = parts.remove(index);
        let with_period = matches!(parts.get(index), Some(&"am" | &"pm"));
        let text = if with_period {
            format!("{} {}", time, parts.remove(index))
        } else {
            time.to_owned()
        };
        let formats = if with_period {
            ["%I:%M %P", "%I:%M:%S %P"]
        } else {
            ["%H:%M", "%H:%M:%S%.f"]
        };
        clock = formats
            .iter()
            .find_map(|fmt| chrono::NaiveTime::parse_from_str(&text, fmt).ok())?;
    }
    let text = parts.join(" ");
    let fields: Vec<_> = text
        .split([' ', ',', '.', '/', '-'])
        .filter(|s| !s.is_empty())
        .collect();
    let [a, b, ..] = fields.as_slice() else {
        return None;
    };
    if fields.len() > 3 {
        return None;
    }
    let c = fields.get(2).copied();
    let month = |s: &str| {
        if !s.bytes().all(|b| b.is_ascii_alphabetic()) {
            return None;
        }
        let prefix = s.get(..3)?;
        [
            "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
        ]
        .iter()
        .position(|m| *m == prefix)
        .map(|i| i as u32 + 1)
    };
    let (year, month, day) = if let Some(m) = month(a) {
        (c.unwrap_or("2001"), m, b.parse().ok()?)
    } else if a.len() == 4 || a.parse::<u32>().ok()? > 31 {
        (*a, month(b).or_else(|| b.parse().ok())?, c?.parse().ok()?)
    } else if let Some(m) = month(b) {
        (c.unwrap_or("2001"), m, a.parse().ok()?)
    } else {
        (c.unwrap_or("2001"), a.parse().ok()?, b.parse().ok()?)
    };
    if !matches!(year.len(), 2 | 4) {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(toFullYear(year)?, month, day)?.and_time(clock);
    match zone {
        Some(offset) => date.and_local_timezone(offset).single().map(|d| d.to_utc()),
        None => localDate(date),
    }
}

fn toFullYear(year: &str) -> Option<i32> {
    let value = year.parse::<i32>().ok()?;
    Some(if year.len() != 2 {
        value
    } else if value < 50 {
        2000 + value
    } else {
        1900 + value
    })
}
