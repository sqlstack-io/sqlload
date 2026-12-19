//! Open a destination on the caller's connection.

use std::sync::Arc;

use crate::adapters::session::_helpers::blocking::opened;
use crate::adapters::session::_helpers::options::parsed;
use crate::adapters::session::models::{
    BigQuerySessionOptions, DatabricksSessionOptions, NoSessionOptions, SessionConnection,
    SessionDestination,
};
use crate::column_types::models::Warehouse;
use crate::loader::errors::LoaderError;

/// The destination a target on `connection` loads into, its names qualified with `database` (the target's), else the connection's; its session opens now, so a connection that cannot be reached fails before planning.
pub(in crate::adapters) async fn connect_session(
    connection: &SessionConnection,
    database: Option<&str>,
) -> Result<SessionDestination, LoaderError> {
    if connection.warehouse == Warehouse::Parquet {
        return Err(LoaderError::Invalid(
            "a caller's session loads into a warehouse; files targets write through SQLLoad's own connections".to_owned(),
        ));
    }
    let database = database
        .map(str::to_owned)
        .or_else(|| connection.database.clone());
    check_options(connection)?;
    let destination = SessionDestination {
        connection: connection.clone(),
        database,
        session: Arc::default(),
        ddl: Arc::default(),
    };
    opened(&destination).await?;
    Ok(destination)
}

/// Fail on a key `connection`'s options name that a caller's session cannot honour; Snowflake's and MotherDuck's adapters parse their own when they connect.
fn check_options(connection: &SessionConnection) -> Result<(), LoaderError> {
    match (connection.warehouse, connection.motherduck) {
        (Warehouse::Snowflake, _) | (Warehouse::DuckDb, true) => Ok(()),
        (Warehouse::Databricks, _) => parsed::<DatabricksSessionOptions>(connection).map(|_| ()),
        (Warehouse::BigQuery, _) => parsed::<BigQuerySessionOptions>(connection).map(|_| ()),
        _ => parsed::<NoSessionOptions>(connection).map(|_| ()),
    }
}
