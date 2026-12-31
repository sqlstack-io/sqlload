//! A DuckDB database file a query reads, opened read-only.

use std::sync::{Arc, Mutex};

use crate::duckdb_source::_helpers::connection::open_read_only;
use crate::duckdb_source::models::{DuckDbReader, ReadOnlyFile};
use crate::query::errors::QueryError;
use crate::query::models::Param;

/// An open DuckDB database file for queries; the connection is shared with any load reading the same file in this process, as DuckDB's file locks require.
#[derive(Debug)]
pub(crate) struct DuckDbQuery {
    pub(crate) file: Mutex<ReadOnlyFile>,
    pub(crate) interrupt: Arc<duckdb::InterruptHandle>,
}

/// Opens the database file `database` read-only.
pub(crate) async fn open(database: &str) -> Result<DuckDbQuery, QueryError> {
    if database == ":memory:" {
        return Err(QueryError::Connect(
            "an in-memory DuckDB database is empty to a query; name a database file".to_owned(),
        ));
    }
    let reader = DuckDbReader {
        database: database.to_owned(),
        memory_limit: None,
        motherduck: None,
        bridge: Arc::default(),
        guard: None,
    };
    let file = tokio::task::spawn_blocking(move || open_read_only(&reader))
        .await
        .map_err(|error| QueryError::Connect(error.to_string()))?
        .map_err(|error| QueryError::Connect(error.to_string()))?;
    let interrupt = file.connection.interrupt_handle();
    Ok(DuckDbQuery {
        file: Mutex::new(file),
        interrupt,
    })
}

/// Binds `params` to `statement`'s `$1`, `$2` and so on.
pub(crate) fn bind(statement: &mut duckdb::Statement<'_>, params: &[Param]) -> duckdb::Result<()> {
    use duckdb::types::{TimeUnit, Value};
    for (index, param) in params.iter().enumerate() {
        let value = match param {
            Param::Null => Value::Null,
            Param::Bool(value) => Value::Boolean(*value),
            Param::Int64(value) => Value::BigInt(*value),
            Param::UInt64(value) => Value::UBigInt(*value),
            Param::Float64(value) => Value::Double(*value),
            Param::Decimal(text) | Param::Text(text) => Value::Text(text.clone()),
            Param::Bytes(bytes) => Value::Blob(bytes.clone()),
            Param::Date(date) => Value::Date32(
                date.signed_duration_since(chrono::NaiveDate::default())
                    .num_days() as i32,
            ),
            Param::Time(time) => Value::Time64(
                TimeUnit::Microsecond,
                time.signed_duration_since(chrono::NaiveTime::MIN)
                    .num_microseconds()
                    .unwrap_or_default(),
            ),
            Param::Timestamp(at) => {
                Value::Timestamp(TimeUnit::Microsecond, at.and_utc().timestamp_micros())
            }
            Param::TimestampTz(at) => {
                Value::Text(at.format("%Y-%m-%d %H:%M:%S%.f+00").to_string())
            }
            Param::Interval {
                months,
                days,
                microseconds,
            } => Value::Interval {
                months: *months,
                days: *days,
                nanos: microseconds.saturating_mul(1000),
            },
        };
        statement.raw_bind_parameter(index + 1, value)?;
    }
    Ok(())
}

/// A DuckDB error as a query error: a refused write reads as read-only.
pub(crate) fn duckdb_error(error: &duckdb::Error) -> QueryError {
    let message = error.to_string();
    if message.contains("read-only mode") || message.contains("read only mode") {
        QueryError::ReadOnly(message)
    } else {
        QueryError::Sql {
            message,
            code: None,
        }
    }
}
