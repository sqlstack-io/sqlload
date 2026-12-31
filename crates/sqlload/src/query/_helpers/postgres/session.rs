//! A Postgres connection a query runs on: opened in the server's time zone, its statements prepared with typed parameters, and every column given its field.

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use bytes::BytesMut;
use tokio_postgres::types::{Format, IsNull, Kind, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Statement};

use crate::postgres_source::main::connection_address::connection_address;
use crate::postgres_source::main::open_postgres::open_postgres;
use crate::postgres_source::models::SessionCancel;
use crate::project::models::ConnectionConfig;
use crate::query::_helpers::postgres::columns::{ColumnPlan, Decoder, plan_column, text_field};
use crate::query::constants::READ_ONLY_SQL_TRANSACTION;
use crate::query::errors::QueryError;
use crate::query::models::Param;

/// An open Postgres connection for queries.
#[derive(Debug)]
pub(crate) struct PostgresQuery {
    /// The connection's settings, to send a cancel request with.
    pub(crate) connection: ConnectionConfig,
    pub(crate) client: Client,
    pub(crate) cancel: SessionCancel,
    /// The session's `TimeZone`, which zoned timestamps are tagged with.
    pub(crate) zone: String,
    /// Held by the query running on the connection, for as long as its stream runs.
    pub(crate) busy: Arc<tokio::sync::Mutex<()>>,
}

/// A prepared statement with the parameters it runs with, and each of its columns' fields and decoders.
pub(crate) struct Prepared {
    pub(crate) statement: Statement,
    pub(crate) params: Vec<Param>,
    pub(crate) schema: Arc<Schema>,
    pub(crate) decoders: Vec<Decoder>,
}

/// Opens `connection` for queries: its own options first, then standard strings, and the server's time zone kept.
pub(crate) async fn open(connection: &ConnectionConfig) -> Result<PostgresQuery, QueryError> {
    let mut address =
        connection_address("connection", Some(connection)).map_err(QueryError::Connect)?;
    address.session.keeps_time_zone = true;
    let ((client, _), cancel) = open_postgres(address)
        .await
        .map_err(|error| QueryError::Connect(error.to_string()))?;
    let zone: String = client
        .query_one("SELECT current_setting('TimeZone')", &[])
        .await
        .map_err(|error| sql_error(&error))?
        .get(0);
    let zone = match zone.parse::<arrow_array::timezone::Tz>() {
        Ok(_) => zone,
        Err(error) => {
            tracing::debug!(%error, "the server's TimeZone is not an IANA zone Arrow reads; query timestamps read in UTC");
            "UTC".to_owned()
        }
    };
    Ok(PostgresQuery {
        connection: connection.clone(),
        client,
        cancel,
        zone,
        busy: Arc::default(),
    })
}

/// Prepares `sql` with `params`' types, the server inferring a NULL's; a column with no binary decoder here is read through a cast to text.
pub(crate) async fn prepare(
    session: &PostgresQuery,
    sql: &str,
    params: &[Param],
) -> Result<Prepared, QueryError> {
    let client = &session.client;
    let inferred = if params.iter().any(|param| matches!(param, Param::Null)) {
        client
            .prepare(sql)
            .await
            .map_err(|error| sql_error(&error))?
            .params()
            .to_vec()
    } else {
        Vec::new()
    };
    let types: Vec<Type> = params
        .iter()
        .enumerate()
        .map(|(index, param)| {
            param_type(param)
                .or_else(|| inferred.get(index).cloned())
                .unwrap_or(Type::TEXT)
        })
        .collect();
    let statement = client
        .prepare_typed(sql, &types)
        .await
        .map_err(|error| sql_error(&error))?;
    let as_text: Vec<bool> = statement
        .columns()
        .iter()
        .map(|column| {
            matches!(
                plan_column(
                    column.name(),
                    column.type_(),
                    column.type_modifier(),
                    &session.zone
                ),
                ColumnPlan::AsText
            )
        })
        .collect();
    if !as_text.contains(&true) {
        return planned(statement, &session.zone, &[], params);
    }
    let sources: Vec<(usize, String)> = statement
        .columns()
        .iter()
        .enumerate()
        .filter(|(index, _)| as_text[*index])
        .map(|(index, column)| (index, type_name(column.type_())))
        .collect();
    let cast = text_cast(sql, &statement, &as_text);
    let statement = client
        .prepare_typed(&cast, &types)
        .await
        .map_err(|error| sql_error(&error))?;
    planned(statement, &session.zone, &sources, params)
}

/// `statement` run with `params`, and the fields and decoders of its columns, those in `cast` (by position, with their source type) being text casts.
fn planned(
    statement: Statement,
    zone: &str,
    cast: &[(usize, String)],
    params: &[Param],
) -> Result<Prepared, QueryError> {
    let mut fields: Vec<Field> = Vec::new();
    let mut decoders: Vec<Decoder> = Vec::new();
    for (index, column) in statement.columns().iter().enumerate() {
        if let Some((_, source)) = cast.iter().find(|(position, _)| *position == index) {
            fields.push(text_field(column.name(), source));
            decoders.push(Decoder::Text);
            continue;
        }
        match plan_column(column.name(), column.type_(), column.type_modifier(), zone) {
            ColumnPlan::Decode(field, decoder) => {
                fields.push(field);
                decoders.push(decoder);
            }
            ColumnPlan::AsText => {
                fields.push(text_field(column.name(), &type_name(column.type_())));
                decoders.push(Decoder::Text);
            }
        }
    }
    let fields: Vec<Field> = fields;
    Ok(Prepared {
        statement,
        params: params.to_vec(),
        schema: Arc::new(Schema::new(fields)),
        decoders,
    })
}

/// `sql` with the columns marked in `as_text` read as text through their type's output function (as `psql` shows them; a `::text` cast can differ, as for `inet`), keeping every column's name, place and NULLs.
fn text_cast(sql: &str, statement: &Statement, as_text: &[bool]) -> String {
    let columns = statement.columns();
    let aliases: Vec<String> = (1..=columns.len()).map(|n| format!("c{n}")).collect();
    let selected: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let value = format!("q.c{}", index + 1);
            let value = if as_text[index] {
                format!("CASE WHEN {value} IS NULL THEN NULL ELSE concat({value}) END")
            } else {
                value
            };
            format!("{value} AS {}", quoted(column.name()))
        })
        .collect();
    let body = sql.trim_end().trim_end_matches(';');
    format!(
        "SELECT {} FROM (\n{body}\n) AS q({})",
        selected.join(", "),
        aliases.join(", ")
    )
}

/// A name quoted as a Postgres identifier.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A type's name as Postgres writes it, arrays as `element[]`.
pub(crate) fn type_name(ty: &Type) -> String {
    match ty.kind() {
        Kind::Array(element) => format!("{}[]", type_name(element)),
        _ => ty.name().to_owned(),
    }
}

/// The type a parameter binds as; `None` for NULL, whose type the server infers.
fn param_type(param: &Param) -> Option<Type> {
    Some(match param {
        Param::Null => return None,
        Param::Bool(_) => Type::BOOL,
        Param::Int64(_) => Type::INT8,
        Param::UInt64(_) | Param::Decimal(_) => Type::NUMERIC,
        Param::Float64(_) => Type::FLOAT8,
        Param::Text(_) => Type::TEXT,
        Param::Bytes(_) => Type::BYTEA,
        Param::Date(_) => Type::DATE,
        Param::Time(_) => Type::TIME,
        Param::Timestamp(_) => Type::TIMESTAMP,
        Param::TimestampTz(_) => Type::TIMESTAMPTZ,
        Param::Interval { .. } => Type::INTERVAL,
    })
}

/// A failed statement as a query error.
pub(crate) fn sql_error(error: &tokio_postgres::Error) -> QueryError {
    match error.as_db_error() {
        Some(db) if db.code().code() == READ_ONLY_SQL_TRANSACTION => {
            QueryError::ReadOnly(db.message().to_owned())
        }
        Some(db) => QueryError::Sql {
            message: db.message().to_owned(),
            code: Some(db.code().code().to_owned()),
        },
        None => QueryError::Sql {
            message: error.to_string(),
            code: None,
        },
    }
}

/// Parameters go as text, which the server reads into the type they were prepared with.
impl ToSql for Param {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let text = match self {
            Param::Null => return Ok(IsNull::Yes),
            Param::Bool(value) => value.to_string(),
            Param::Int64(value) => value.to_string(),
            Param::UInt64(value) => value.to_string(),
            Param::Float64(value) if value.is_nan() => "NaN".to_owned(),
            Param::Float64(value) if value.is_infinite() && value.is_sign_positive() => {
                "Infinity".to_owned()
            }
            Param::Float64(value) if value.is_infinite() => "-Infinity".to_owned(),
            Param::Float64(value) => format!("{value:?}"),
            Param::Decimal(text) | Param::Text(text) => text.clone(),
            Param::Bytes(bytes) => {
                let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
                format!("\\x{hex}")
            }
            Param::Date(date) => date.format("%Y-%m-%d").to_string(),
            Param::Time(time) => time.format("%H:%M:%S%.f").to_string(),
            Param::Timestamp(at) => at.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
            Param::TimestampTz(at) => at.format("%Y-%m-%d %H:%M:%S%.f+00").to_string(),
            Param::Interval {
                months,
                days,
                microseconds,
            } => format!("{months} months {days} days {microseconds} microseconds"),
        };
        out.extend_from_slice(text.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
}
