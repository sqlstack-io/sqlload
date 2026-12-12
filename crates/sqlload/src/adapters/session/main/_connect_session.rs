//! Open a destination on the caller's connection.

use std::sync::Arc;

use crate::adapters::session::_helpers::blocking::opened;
use crate::adapters::session::_helpers::options::parsed;
use crate::adapters::session::models::{
    DatabricksSessionOptions, NoSessionOptions, SessionConnection, SessionDestination,
};
use crate::adapters::snowflake::models::ExternalStage;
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
    let destination = SessionDestination {
        stage: session_stage(connection)?,
        connection: connection.clone(),
        database,
        session: Arc::default(),
        ddl: Arc::default(),
    };
    opened(&destination).await?;
    Ok(destination)
}

/// The existing external stage `connection`'s Snowflake `load_method` names; any other key a session cannot honour fails, as it has no route through a caller's session.
fn session_stage(
    connection: &SessionConnection,
) -> Result<Option<Box<ExternalStage>>, LoaderError> {
    match (connection.warehouse, connection.motherduck) {
        (Warehouse::Snowflake, _) | (Warehouse::DuckDb, true) => Ok(None),
        (Warehouse::Databricks, _) => {
            let _: DatabricksSessionOptions = parsed(connection)?;
            Ok(None)
        }
        _ => {
            let _: NoSessionOptions = parsed(connection)?;
            Ok(None)
        }
    }
}
