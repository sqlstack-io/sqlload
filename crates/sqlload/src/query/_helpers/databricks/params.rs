//! A query's `$n` placeholders as Databricks named parameter markers, and each parameter as the Statement Execution API takes it.

use serde_json::{Value, json};

use crate::query::_helpers::statement::params::{Lexing, renamed};
use crate::query::constants::DATABRICKS_MAX_DECIMAL_PRECISION;
use crate::query::errors::QueryError;
use crate::query::models::Param;

/// `sql` with each `$n` as the marker `:pn` (`unhex(:pn)` for bytes, sent as hex), and the `parameters` entries binding them; an interval with months and also days or time is refused before anything is sent, as Databricks holds one or the other.
pub(crate) fn bound(sql: &str, params: &[Param]) -> Result<(String, Vec<Value>), QueryError> {
    let entries = params
        .iter()
        .enumerate()
        .map(|(index, param)| parameter(index + 1, param))
        .collect::<Result<Vec<Value>, QueryError>>()?;
    let sql = renamed(sql, Lexing::Databricks, |number| {
        match params.get(number.wrapping_sub(1)) {
            Some(Param::Bytes(_)) => format!("unhex(:p{number})"),
            _ => format!(":p{number}"),
        }
    });
    Ok((sql, entries))
}

/// The `parameters` entry binding `param` to `:p{number}`.
fn parameter(number: usize, param: &Param) -> Result<Value, QueryError> {
    let (kind, value) = typed_value(param)?;
    let mut entry = json!({ "name": format!("p{number}"), "type": kind });
    if let Some(value) = value {
        entry["value"] = Value::from(value);
    }
    Ok(entry)
}

/// `param`'s Databricks type and its value as Databricks reads the text; `None` for NULL.
fn typed_value(param: &Param) -> Result<(String, Option<String>), QueryError> {
    let typed = |kind: &str, value: String| (kind.to_owned(), Some(value));
    Ok(match param {
        Param::Null => ("STRING".to_owned(), None),
        Param::Bool(value) => typed("BOOLEAN", value.to_string()),
        Param::Int64(value) => typed("BIGINT", value.to_string()),
        Param::UInt64(value) => typed("DECIMAL(20,0)", value.to_string()),
        Param::Float64(value) => typed("DOUBLE", float_text(*value)),
        Param::Decimal(text) => (decimal_type(text)?, Some(text.clone())),
        Param::Text(text) => typed("STRING", text.clone()),
        Param::Bytes(bytes) => typed("STRING", hex(bytes)),
        Param::Date(date) => typed("DATE", date.format("%Y-%m-%d").to_string()),
        Param::Time(time) => typed("STRING", time.format("%H:%M:%S%.6f").to_string()),
        Param::Timestamp(at) => typed(
            "TIMESTAMP_NTZ",
            at.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
        ),
        Param::TimestampTz(at) => typed(
            "TIMESTAMP",
            at.format("%Y-%m-%d %H:%M:%S%.6f+00:00").to_string(),
        ),
        Param::Interval {
            months,
            days,
            microseconds,
        } => interval(*months, *days, *microseconds)?,
    })
}

/// A float as Databricks reads one, its non-finite values by name.
fn float_text(value: f64) -> String {
    match value {
        value if value.is_nan() => "NaN".to_owned(),
        value if value == f64::INFINITY => "Infinity".to_owned(),
        value if value == f64::NEG_INFINITY => "-Infinity".to_owned(),
        value => value.to_string(),
    }
}

/// The `DECIMAL(p,s)` that holds the decimal text exactly, keeping its written scale, or only as many trailing zeros as fit in Databricks' 38 digits.
fn decimal_type(text: &str) -> Result<String, QueryError> {
    let digits = text.trim_start_matches(['-', '+']);
    let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let integer = integer.trim_start_matches('0').len();
    let needed = fraction.trim_end_matches('0').len();
    let room = usize::from(DATABRICKS_MAX_DECIMAL_PRECISION).saturating_sub(integer);
    let scale = fraction.len().min(room).max(needed);
    let precision = (integer + scale).max(1);
    match precision <= usize::from(DATABRICKS_MAX_DECIMAL_PRECISION) {
        true => Ok(format!("DECIMAL({precision},{scale})")),
        false => Err(QueryError::Sql {
            message: format!("the decimal {text} has {precision} digits, more than Databricks' 38"),
            code: None,
        }),
    }
}

/// Bytes as lower-case hex, which the marker's `unhex` reads back.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// An interval as `INTERVAL YEAR TO MONTH` text (`Y-M`) or `INTERVAL DAY TO SECOND` text (`D H:M:S.F`), each with its sign in front.
fn interval(
    months: i32,
    days: i32,
    microseconds: i64,
) -> Result<(String, Option<String>), QueryError> {
    if months != 0 && (days != 0 || microseconds != 0) {
        return Err(QueryError::Sql {
            message: "a Databricks interval holds months or days and time, not both; bind them as two parameters".to_owned(),
            code: None,
        });
    }
    if months != 0 {
        let whole = i64::from(months).unsigned_abs();
        let sign = if months < 0 { "-" } else { "" };
        return Ok((
            "INTERVAL YEAR TO MONTH".to_owned(),
            Some(format!("{sign}{}-{}", whole / 12, whole % 12)),
        ));
    }
    let total = i128::from(days) * 86_400_000_000 + i128::from(microseconds);
    let sign = if total < 0 { "-" } else { "" };
    let micros = total.unsigned_abs();
    let seconds = micros / 1_000_000;
    Ok((
        "INTERVAL DAY TO SECOND".to_owned(),
        Some(format!(
            "{sign}{} {:02}:{:02}:{:02}.{:06}",
            seconds / 86_400,
            seconds / 3600 % 24,
            seconds / 60 % 60,
            seconds % 60,
            micros % 1_000_000,
        )),
    ))
}
