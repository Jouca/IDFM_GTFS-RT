//! Time, string, CSV, HTTP and file helpers shared across the crate.

use std::fs;
use std::io::{self, Read};
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Europe::Paris;
use chrono_tz::Tz;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, BoxError>;

/// Current instant as epoch seconds.
pub fn now_epoch() -> i64 {
    Utc::now().timestamp()
}

/// An epoch second seen from Paris.
pub fn paris(epoch: i64) -> DateTime<Tz> {
    DateTime::<Utc>::from_timestamp(epoch, 0)
        .unwrap_or_default()
        .with_timezone(&Paris)
}

/// Parses an ISO 8601 / RFC 3339 timestamp into epoch seconds.
pub fn parse_instant(value: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(value).ok().map(|d| d.timestamp())
}

/// Epoch second of a Paris local date-time (earliest offset when ambiguous, shifted forward in a gap).
pub fn paris_local_epoch(local: NaiveDateTime) -> i64 {
    match Paris.from_local_datetime(&local).earliest() {
        Some(d) => d.timestamp(),
        None => Paris
            .from_local_datetime(&(local + chrono::Duration::hours(1)))
            .earliest()
            .map_or(0, |d| d.timestamp()),
    }
}

/// Epoch second of midnight (Paris) at the start of `date`.
pub fn day_start(date: NaiveDate) -> i64 {
    paris_local_epoch(date.and_hms_opt(0, 0, 0).expect("midnight"))
}

/// `YYYYMMDD` form of a date.
pub fn yyyymmdd(date: NaiveDate) -> String {
    date.format("%Y%m%d").to_string()
}

/// `YYYYMMDD` form of a date as an integer, the representation used by the calendar tables.
pub fn date_key(date: NaiveDate) -> u32 {
    date.year() as u32 * 10_000 + date.month() * 100 + date.day()
}

/// Midnight epoch of a `YYYYMMDD` service date, falling back to today's when missing or malformed.
pub fn service_day_start(start_date: &str, now: i64) -> i64 {
    day_start(NaiveDate::parse_from_str(start_date, "%Y%m%d").unwrap_or_else(|_| paris(now).date_naive()))
}

/// Splits like Java's `String.split(":")`: trailing empty segments are dropped.
pub fn split_colon(value: &str) -> Vec<&str> {
    let mut parts: Vec<&str> = value.split(':').collect();
    while parts.len() > 1 && parts.last() == Some(&"") {
        parts.pop();
    }
    parts
}

/// True for a non-empty string made of ASCII digits only.
pub fn is_digits(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

/// Splits one CSV line, honouring double quotes.
pub fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                if in_quotes && chars.peek() == Some(&'"') {
                    current.push('"');
                    chars.next();
                } else {
                    in_quotes = !in_quotes;
                }
            }
            ',' if !in_quotes => fields.push(std::mem::take(&mut current)),
            _ => current.push(c),
        }
    }
    fields.push(current);
    fields
}

/// Joins fields into a CSV line, quoting those that need it.
pub fn join_csv_line<S: AsRef<str>>(fields: &[S]) -> String {
    let mut out = String::new();
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let field = field.as_ref();
        if field.contains(',') || field.contains('"') || field.contains('\n') {
            out.push('"');
            out.push_str(&field.replace('"', "\"\""));
            out.push('"');
        } else {
            out.push_str(field);
        }
    }
    out
}

/// Opens an HTTP GET, transparently decompressing gzip. A non-2xx status is an error.
pub fn http_get(
    url: &str,
    headers: &[(&str, &str)],
    connect: Duration,
    total: Duration,
) -> Result<Box<dyn Read + Send>> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_connect(Some(connect))
        .timeout_global(Some(total))
        .build()
        .into();
    let mut request = agent.get(url);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.call()?;
    Ok(Box::new(response.into_body().into_with_config().limit(u64::MAX).reader()))
}

/// Writes through a temporary file and a rename, so a reader never sees a truncated file.
pub fn write_atomically(target: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut name = target.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let tmp = target.with_file_name(name);
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, target)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csv_round_trip_keeps_quotes_and_commas() {
        let fields = parse_csv_line(r#"a,"b,c","d ""e""",,"#);
        assert_eq!(fields, ["a", "b,c", "d \"e\"", "", ""]);
        assert_eq!(join_csv_line(&fields), r#"a,"b,c","d ""e""",,"#);
    }

    #[test]
    fn split_colon_drops_trailing_empties() {
        assert_eq!(split_colon("A:VehicleJourney::id:LOC"), ["A", "VehicleJourney", "", "id", "LOC"]);
        assert_eq!(split_colon("STIF:StopPoint:Q:12:").len(), 4);
    }

    #[test]
    fn paris_midnight_follows_daylight_saving() {
        let winter = NaiveDate::from_ymd_opt(2026, 1, 15).unwrap();
        let summer = NaiveDate::from_ymd_opt(2026, 7, 15).unwrap();
        assert_eq!(day_start(winter), parse_instant("2026-01-14T23:00:00Z").unwrap());
        assert_eq!(day_start(summer), parse_instant("2026-07-14T22:00:00Z").unwrap());
    }
}
