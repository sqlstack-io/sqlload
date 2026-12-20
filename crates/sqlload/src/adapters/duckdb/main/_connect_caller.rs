//! DuckDB's own destination through a caller's session.

use std::sync::Arc;

use crate::adapters::duckdb::models::{
    DuckDbConnection, DuckDbDestination, MotherDuckCallerOptions,
};
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::project::models::MotherDuckLoadMethod;

/// The destination through the caller's `session`, which inserts each batch from a Parquet file on this machine, with no memory budget of SQLLoad's. A MotherDuck session's `load_method` may only be `local`: its options cannot name the s3 or gcs connection SQLLoad writes an external stage's chunks with.
pub(in crate::adapters) fn connect_caller(
    session: SessionDestination,
) -> Result<DuckDbDestination, LoaderError> {
    let refused = |reason: &str| {
        LoaderError::Invalid(format!(
            "a caller's {} session cannot take its options: {reason}",
            session.connection.kind()
        ))
    };
    let options: MotherDuckCallerOptions = serde_json::from_value(serde_json::Value::Object(
        session.connection.options.clone(),
    ))
    .map_err(|error| refused(&error.to_string()))?;
    let local = matches!(
        options.load_method,
        None | Some(MotherDuckLoadMethod::Local {})
    );
    local
        .then_some(())
        .ok_or_else(|| {
            refused("load_method external_stage: a caller's MotherDuck session sends rows from this machine")
        })?;
    Ok(DuckDbDestination {
        ddl: session.ddl.clone(),
        motherduck: session.connection.motherduck,
        bridge_duckdb: String::new(),
        memory: None,
        own_limit: None,
        unflushed: Arc::default(),
        secrets: Arc::default(),
        stage: None,
        written: None,
        unvacuumed: false,
        connection: DuckDbConnection::Caller(Box::new(session)),
    })
}
