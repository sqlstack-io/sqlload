//! Open a destination on the caller's connection.

use std::sync::Arc;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::_helpers::blocking::opened;
use crate::adapters::session::_helpers::options::{parsed, refused};
use crate::adapters::session::models::{
    DatabricksSessionOptions, MotherDuckSessionOptions, NoSessionOptions, SessionConnection,
    SessionDestination, SnowflakeSessionOptions,
};
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::models::{ExternalStage, ForcedStage, StageObject};
use crate::column_types::models::Warehouse;
use crate::loader::errors::LoaderError;
use crate::project::models::MotherDuckLoadMethod;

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

/// The existing external stage `connection`'s Snowflake `load_method` names; any other key a session cannot honour fails, as it has no route through a caller's session.
fn session_stage(
    connection: &SessionConnection,
    database: Option<&str>,
) -> Result<Option<Box<ExternalStage>>, LoaderError> {
    match (connection.warehouse, connection.motherduck) {
        (Warehouse::Snowflake, _) => {}
        (Warehouse::DuckDb, true) => {
            let options: MotherDuckSessionOptions = parsed(connection)?;
            return match options.load_method {
                None | Some(MotherDuckLoadMethod::Local {}) => Ok(None),
                Some(MotherDuckLoadMethod::ExternalStage { .. }) => Err(refused(
                    connection,
                    "load_method external_stage: a caller's MotherDuck session sends rows from this machine",
                )),
            };
        }
        (Warehouse::Databricks, _) => {
            let options: DatabricksSessionOptions = parsed(connection)?;
            return match options.volume {
                None => Ok(None),
                Some(_) => Err(refused(
                    connection,
                    "volume: a caller's Databricks session has no staging volume",
                )),
            };
        }
        _ => {
            let _: NoSessionOptions = parsed(connection)?;
            return Ok(None);
        }
    }
    let options: SnowflakeSessionOptions = parsed(connection)?;
    let Some(load_method) = options.load_method else {
        return Ok(None);
    };
    let home = TableName {
        database: database.map(str::to_owned),
        schema: String::new(),
        table: String::new(),
    };
    match forced_stage(&load_method, home).map_err(|reason| refused(connection, &reason))? {
        ForcedStage::External(stage) if matches!(stage.object, StageObject::Existing { .. }) => {
            Ok(Some(stage))
        }
        _ => Err(refused(
            connection,
            "load_method: only external_stage with the name of an existing stage, which Snowflake COPYs a files source's files from",
        )),
    }
}
