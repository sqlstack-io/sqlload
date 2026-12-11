//! The destination a caller's session reaches.

use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseLink};
use crate::adapters::dispatch::models::Destination;
use crate::adapters::session::models::{Primitive, SessionDestination};
use crate::column_types::models::Warehouse;
use crate::loader::errors::LoaderError;

/// The warehouse's own destination, reached through the caller's `session`, where the warehouse has one that runs through a caller; otherwise the session's own destination. A ClickHouse session must take rows as an `INSERT`'s input.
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
        _ => Ok(Destination::Session(Box::new(session))),
    }
}
