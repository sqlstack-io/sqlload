//! Snowflake's own destination through a caller's session.

use std::sync::Arc;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::models::{Primitive, SessionDestination};
use crate::adapters::snowflake::constants::FILE_STAGE_WITH_EXTERNAL;
use crate::adapters::snowflake::main::stage::_file_stage::file_stage;
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::models::{
    ForcedStage, SnowflakeCallerOptions, SnowflakeDestination, SnowflakeLink,
};
use crate::loader::errors::LoaderError;
use crate::project::main::snowflake_stage_location::snowflake_stage_location;
use crate::project::models::{LoadMethod, ProjectConfig};

/// The destination through the caller's `session`, loading into the session's database by the route its `load_method` sets, the user stage when it sets none, and each files table its `file_stage` covers through that stage, with `schema` the target's loader schema, where a managed external stage lives. Refused without a database, without named results, or with `streaming`, which needs SQLLoad's own credentials.
pub(in crate::adapters) fn connect_caller(
    project: &ProjectConfig,
    session: SessionDestination,
    schema: &str,
) -> Result<SnowflakeDestination, LoaderError> {
    let connection = &session.connection;
    let refused = |reason: &str| {
        LoaderError::Invalid(format!(
            "a caller's snowflake session cannot load: {reason}"
        ))
    };
    let database = session
        .database
        .clone()
        .ok_or_else(|| refused("it names no database, which tables load into"))?;
    connection
        .caller
        .supports(Primitive::NamedRows)
        .then_some(())
        .ok_or_else(|| refused("it must implement query_named"))?;
    let home = TableName {
        database: Some(database.clone()),
        schema: schema.to_owned(),
        table: String::new(),
    };
    let options: SnowflakeCallerOptions =
        serde_json::from_value(serde_json::Value::Object(connection.options.clone()))
            .map_err(|error| refused(&error.to_string()))?;
    let method = options
        .load_method
        .map_or(LoadMethod::InternalUserStage {}, |method| *method);
    let connected = snowflake_stage_location(project, "the session's load_method", &method)
        .map_err(|reason| refused(&reason))?;
    let stage =
        forced_stage(&method, home.clone(), connected).map_err(|reason| refused(&reason))?;
    let file_stage = file_stage(
        project,
        options.file_stage.as_ref(),
        (home, "the session's file_stage"),
    )
    .map_err(|reason| refused(&reason))?;
    (file_stage.is_none() || !matches!(stage, ForcedStage::External(_)))
        .then_some(())
        .ok_or_else(|| refused(FILE_STAGE_WITH_EXTERNAL))?;
    (stage != ForcedStage::Streaming)
        .then_some(())
        .ok_or_else(|| {
            refused("load_method streaming: Snowpipe Streaming needs SQLLoad's own credentials")
        })?;
    Ok(SnowflakeDestination {
        database,
        ddl: session.ddl.clone(),
        stage,
        file_stage,
        stage_checks: Arc::default(),
        link: SnowflakeLink::Caller(Box::new(session)),
    })
}
