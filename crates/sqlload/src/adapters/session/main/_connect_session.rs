//! Open a destination on the caller's connection.

use std::sync::Arc;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::_helpers::blocking::opened;
use crate::adapters::session::models::{SessionConnection, SessionDestination};
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::models::{ExternalStage, ForcedStage, StageObject};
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
        stage: session_stage(connection, database.as_deref())?,
        connection: connection.clone(),
        database,
        session: Arc::default(),
        ddl: Arc::default(),
    };
    opened(&destination).await?;
    Ok(destination)
}

/// The existing external stage `connection`'s `load_method` names; any other `load_method` fails, as no other one has a route through a caller's session.
fn session_stage(
    connection: &SessionConnection,
    database: Option<&str>,
) -> Result<Option<Box<ExternalStage>>, LoaderError> {
    let Some(load_method) = connection.load_method.as_deref() else {
        return Ok(None);
    };
    let refused = |reason: &str| {
        LoaderError::Invalid(format!(
            "a caller's {} session cannot take this load_method: {reason}",
            connection.kind()
        ))
    };
    if connection.warehouse != Warehouse::Snowflake {
        return Err(refused("load_method is Snowflake's only"));
    }
    let home = TableName {
        database: database.map(str::to_owned),
        schema: String::new(),
        table: String::new(),
    };
    match forced_stage(load_method, home).map_err(|reason| refused(&reason))? {
        ForcedStage::External(stage) if matches!(stage.object, StageObject::Existing { .. }) => {
            Ok(Some(stage))
        }
        _ => Err(refused(
            "only external_stage with the name of an existing stage, which Snowflake COPYs a files source's files from",
        )),
    }
}
