//! A DuckDB database file a query reads, opened read-only.

use std::sync::{Arc, Mutex};

use crate::duckdb_source::constants::MEMORY_DATABASE;
use crate::duckdb_source::main::open_database_file::open_database_file;
use crate::duckdb_source::models::ReadOnlyFile;
use crate::query::constants::MOTHERDUCK_TOKEN_OPTION;
use crate::query::errors::QueryError;
use crate::query::models::Param;

/// An open DuckDB database for queries: a file, its instance shared with any load reading it in this process as DuckDB's file locks require, or a MotherDuck database.
pub(crate) struct DuckDbQuery {
    pub(crate) database: Mutex<Opened>,
    pub(crate) interrupt: Arc<duckdb::InterruptHandle>,
    /// The MotherDuck token as its connection string holds it, kept out of every error.
    secret: Option<String>,
}

impl DuckDbQuery {
    /// A DuckDB error on this database as a query error, its token redacted.
    pub(crate) fn error(&self, error: &duckdb::Error) -> QueryError {
        let error = duckdb_error(error);
        let Some(secret) = &self.secret else {
            return error;
        };
        match error {
            QueryError::ReadOnly(message) => QueryError::ReadOnly(redacted(&message, secret)),
            QueryError::Sql { message, code } => QueryError::Sql {
                message: redacted(&message, secret),
                code,
            },
            other => other,
        }
    }
}

/// `message` with `secret` replaced.
fn redacted(message: &str, secret: &str) -> String {
    message.replace(secret, "<redacted>")
}

/// The database it reads; duckdb's interrupt handle shows nothing.
impl std::fmt::Debug for DuckDbQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DuckDbQuery")
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

/// The database a DuckDB query connection reads; a MotherDuck one with the path its messages show, as its connection's own path holds the token.
pub(crate) enum Opened {
    File(ReadOnlyFile),
    MotherDuck {
        connection: duckdb::Connection,
        shown: String,
    },
}

/// A file by its connection, a MotherDuck database by its shown path alone.
impl std::fmt::Debug for Opened {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(file) => formatter.debug_tuple("File").field(file).finish(),
            Self::MotherDuck { shown, .. } => {
                formatter.debug_tuple("MotherDuck").field(shown).finish()
            }
        }
    }
}

impl Opened {
    pub(crate) fn connection(&self) -> &duckdb::Connection {
        match self {
            Self::File(file) => &file.connection,
            Self::MotherDuck { connection, .. } => connection,
        }
    }
}

/// Opens the database file `database` read-only.
pub(crate) async fn open(database: &str) -> Result<DuckDbQuery, QueryError> {
    if database == MEMORY_DATABASE {
        return Err(QueryError::Connect(
            "an in-memory DuckDB database is empty to a query; name a database file".to_owned(),
        ));
    }
    let database = database.to_owned();
    let file = tokio::task::spawn_blocking(move || open_database_file(&database))
        .await
        .map_err(|error| QueryError::Connect(error.to_string()))?
        .map_err(|error| QueryError::Connect(error.to_string()))?;
    let interrupt = file.connection.interrupt_handle();
    Ok(DuckDbQuery {
        database: Mutex::new(Opened::File(file)),
        interrupt,
        secret: None,
    })
}

/// Opens MotherDuck database `database` read-only through DuckDB's own `motherduck` extension, signed in with `token` or the `motherduck_token` variable.
pub(crate) async fn open_motherduck(
    database: Option<&str>,
    token: Option<&sqlload_auth::auth::models::Secret>,
) -> Result<DuckDbQuery, QueryError> {
    let (path, shown) =
        crate::query::_helpers::duckdb::motherduck::connection_string(database, token, variable)?;
    let secret = path
        .rsplit_once(MOTHERDUCK_TOKEN_OPTION)
        .map(|(_, token)| token.to_owned());
    let opened = shown.clone();
    let connection = tokio::task::spawn_blocking(move || {
        let config = duckdb::Config::default().access_mode(duckdb::AccessMode::ReadOnly)?;
        Ok(connect_motherduck(&path, &opened, config))
    })
    .await
    .map_err(|error| QueryError::Connect(error.to_string()))?
    .map_err(|error: duckdb::Error| QueryError::Connect(error.to_string()))??;
    let interrupt = connection.interrupt_handle();
    Ok(DuckDbQuery {
        database: Mutex::new(Opened::MotherDuck { connection, shown }),
        interrupt,
        secret,
    })
}

/// Environment variable `name`, or `None` when it is unset or not Unicode.
fn variable(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            tracing::warn!(
                name,
                "an environment variable is not Unicode, so it is ignored"
            );
            None
        }
    }
}

/// Opens connection string `path` (shown as `shown`) with DuckDB `config`, its `md:` path loading DuckDB's `motherduck` extension; the token never reaches the message.
pub(crate) fn connect_motherduck(
    path: &str,
    shown: &str,
    config: duckdb::Config,
) -> Result<duckdb::Connection, QueryError> {
    duckdb::Connection::open_with_flags(path, config).map_err(|error| {
        let message = error.to_string();
        let message = match path.rsplit_once(MOTHERDUCK_TOKEN_OPTION) {
            Some((_, token)) => redacted(&message, token),
            None => message,
        };
        QueryError::Connect(format!("cannot open {shown}: {message}"))
    })
}

/// `params` as the values DuckDB binds to `$1`, `$2` and so on.
pub(crate) fn values(params: &[Param]) -> Vec<duckdb::types::Value> {
    use duckdb::types::{TimeUnit, Value};
    params
        .iter()
        .map(|param| match param {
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
            Param::TimestampTz(at) => Value::Text(at.format("%Y-%m-%d %H:%M:%S%.f+00").to_string()),
            Param::Interval {
                months,
                days,
                microseconds,
            } => Value::Interval {
                months: *months,
                days: *days,
                nanos: microseconds.saturating_mul(1000),
            },
        })
        .collect()
}

/// A DuckDB error as a query error: a refused write reads as read-only.
fn duckdb_error(error: &duckdb::Error) -> QueryError {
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
