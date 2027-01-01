//! A query's `$n` placeholders as BigQuery named parameters `@pN`, and each [`Param`] as a `queryParameters` entry.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};

use crate::query::_helpers::statement::params::{Lexing, renamed};
use crate::query::constants::{NUMERIC_FRACTION_DIGITS, NUMERIC_INTEGER_DIGITS};
use crate::query::models::Param;

/// The `configuration.query` object that runs `sql` with `params` bound: standard SQL, `$n` renamed to `@pN`, the parameters named.
pub(crate) fn query_config(sql: &str, params: &[Param]) -> Value {
    let mut query = json!({
        "query": renamed(sql, Lexing::GoogleSql, |n| format!("@p{n}")),
        "useLegacySql": false,
    });
    if !params.is_empty() {
        query["parameterMode"] = json!("NAMED");
        query["queryParameters"] = params
            .iter()
            .enumerate()
            .map(|(index, param)| parameter(index + 1, param))
            .collect();
    }
    query
}

/// The `queryParameters` entry binding `param` to `@p{number}`.
fn parameter(number: usize, param: &Param) -> Value {
    let (kind, value) = typed_value(param);
    let value = match value {
        Some(value) => json!({ "value": value }),
        None => json!({}),
    };
    json!({
        "name": format!("p{number}"),
        "parameterType": { "type": kind },
        "parameterValue": value,
    })
}

/// `param`'s BigQuery type and its value as BigQuery's text; `None` for NULL.
fn typed_value(param: &Param) -> (&'static str, Option<String>) {
    match param {
        Param::Null => ("STRING", None),
        Param::Bool(value) => ("BOOL", Some(value.to_string())),
        Param::Int64(value) => ("INT64", Some(value.to_string())),
        Param::UInt64(value) => ("NUMERIC", Some(value.to_string())),
        Param::Float64(value) => ("FLOAT64", Some(float_text(*value))),
        Param::Decimal(text) => (decimal_type(text), Some(text.clone())),
        Param::Text(text) => ("STRING", Some(text.clone())),
        Param::Bytes(bytes) => ("BYTES", Some(STANDARD.encode(bytes))),
        Param::Date(date) => ("DATE", Some(date.format("%Y-%m-%d").to_string())),
        Param::Time(time) => ("TIME", Some(time.format("%H:%M:%S%.6f").to_string())),
        Param::Timestamp(at) => (
            "DATETIME",
            Some(at.format("%Y-%m-%d %H:%M:%S%.6f").to_string()),
        ),
        Param::TimestampTz(at) => (
            "TIMESTAMP",
            Some(at.format("%Y-%m-%d %H:%M:%S%.6f+00:00").to_string()),
        ),
        Param::Interval {
            months,
            days,
            microseconds,
        } => (
            "INTERVAL",
            Some(interval_text(*months, *days, *microseconds)),
        ),
    }
}

/// A float as BigQuery reads one, its non-finite values by name.
fn float_text(value: f64) -> String {
    match value {
        value if value.is_nan() => "NaN".to_owned(),
        value if value == f64::INFINITY => "Infinity".to_owned(),
        value if value == f64::NEG_INFINITY => "-Infinity".to_owned(),
        value => value.to_string(),
    }
}

/// `NUMERIC` for a decimal that fits it (29 integer and 9 fraction digits), `BIGNUMERIC` for a wider one.
fn decimal_type(text: &str) -> &'static str {
    let digits = text.trim_start_matches(['-', '+']);
    let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let integer = integer.trim_start_matches('0').len();
    let fraction = fraction.trim_end_matches('0').len();
    match integer <= NUMERIC_INTEGER_DIGITS && fraction <= NUMERIC_FRACTION_DIGITS {
        true => "NUMERIC",
        false => "BIGNUMERIC",
    }
}

/// An interval in BigQuery's canonical form `Y-M D H:M:S.F`, each of its three parts carrying its own sign.
fn interval_text(months: i32, days: i32, microseconds: i64) -> String {
    let sign = |negative: bool| if negative { "-" } else { "" };
    let whole_months = i64::from(months).unsigned_abs();
    let micros = microseconds.unsigned_abs();
    let seconds = micros / 1_000_000;
    format!(
        "{}{}-{} {days} {}{}:{}:{}.{:06}",
        sign(months < 0),
        whole_months / 12,
        whole_months % 12,
        sign(microseconds < 0),
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        micros % 1_000_000,
    )
}
