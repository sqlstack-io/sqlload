//! The destination a caller's session reaches.

use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseLink};
use std::sync::Arc;

use crate::adapters::dispatch::models::Destination;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::adapters::session::models::{Primitive, SessionDestination};
use crate::column_types::models::Warehouse;
use crate::loader::errors::LoaderError;

/// The warehouse's own destination, reached through the caller's `session`, where the warehouse has one that runs through a caller; otherwise the session's own destination. A ClickHouse session must take rows as an `INSERT`'s input; a DuckDB or MotherDuck session inserts each batch from a Parquet file on this machine, with no memory budget of SQLLoad's.
pub(in crate::adapters) fn caller_destination(
    session: SessionDestination,
) -> Result<Destination, LoaderError> {
    match session.connection.warehouse {
        Warehouse::ClickHouse => match session.connection.caller.supports(Primitive::CopyIn) {
            true => Ok(Destination::ClickHouse(Box::new(ClickHouseDestination {
                ddl: session.ddl.clone(),
                link: ClickHouseLink::Caller(Box::new(session)),
            }))),
            false => Err(LoaderError::Invalid(
                "a caller's ClickHouse session must implement copy_in, which sends rows as an INSERT's input".to_owned(),
            )),
        },
        Warehouse::DuckDb => Ok(Destination::DuckDb(DuckDbDestination {
            ddl: session.ddl.clone(),
            motherduck: session.connection.motherduck,
            bridge_duckdb: String::new(),
            memory: None,
            own_limit: None,
            unflushed: Arc::default(),
            secrets: Arc::default(),
            stage: None,
            connection: DuckDbConnection::Caller(Box::new(session)),
        })),
        _ => Ok(Destination::Session(Box::new(session))),
    }
}
