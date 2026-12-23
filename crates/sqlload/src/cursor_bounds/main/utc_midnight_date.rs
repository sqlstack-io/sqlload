//! The date a midnight-UTC timestamp falls on, as a date cursor reads it.

/// The UTC date an RFC 3339 timestamp at midnight UTC falls on, which a date cursor reads as that date; `None` for any other value.
pub fn utc_midnight_date(value: &str) -> Option<String> {
    let Ok(instant) = chrono::DateTime::parse_from_rfc3339(value.trim()) else {
        return None;
    };
    let instant = instant.naive_utc();
    (instant.time() == chrono::NaiveTime::MIN)
        .then(|| instant.date().format("%Y-%m-%d").to_string())
}
