//! Open the destination a target loads into through a connection SQLLoad opens itself.

use crate::adapters::bigquery::main::session::_connect_bigquery::connect_bigquery;
use crate::adapters::clickhouse::main::session::_connect_clickhouse::connect_clickhouse;
use crate::adapters::contract::models::TableName;
use crate::adapters::databricks::main::session::_connect_databricks::connect_databricks;
use crate::adapters::dispatch::models::Destination;
#[cfg(feature = "duckdb")]
use crate::adapters::duckdb::main::_open_target::open_target;
use crate::adapters::files::models::FilesDestination;
use crate::adapters::postgres::main::session::_open_postgres::open_postgres;
use crate::adapters::snowflake::main::session::_connect_snowflake::connect_snowflake;
use crate::adapters::snowflake::main::stage::_file_stage::file_stage;
use crate::adapters::snowflake::main::stage::_forced_stage::forced_stage;
use crate::adapters::snowflake::models::SnowflakeAccount;
use crate::loader::errors::LoaderError;
use crate::project::main::snowflake_auth::snowflake_auth;
use crate::project::main::snowflake_settings::snowflake_settings;
use crate::project::main::snowflake_stage_location::snowflake_stage_location;
use crate::project::models::{ConnectionConfig, ProjectConfig, TargetConfig};
use crate::store_paths::main::connection_store::connection_store;

/// The destination target `name` loads into through `connection`, which SQLLoad opens itself.
pub(in crate::adapters) fn own_destination(
    project: &ProjectConfig,
    (name, target): (&str, &TargetConfig),
    connection: Option<&ConnectionConfig>,
) -> Result<Destination, LoaderError> {
    let destination = match connection {
        #[cfg(feature = "duckdb")]
        Some(ConnectionConfig::DuckDb { .. } | ConnectionConfig::MotherDuck { .. }) => {
            Destination::DuckDb(open_target(project, target)?)
        }
        #[cfg(not(feature = "duckdb"))]
        Some(ConnectionConfig::DuckDb { .. } | ConnectionConfig::MotherDuck { .. }) => {
            return Err(LoaderError::Invalid(format!(
                "target {name:?}: this sqlload was built without DuckDB (cargo feature \"duckdb\")"
            )));
        }
        Some(connection @ ConnectionConfig::Snowflake { .. }) => {
            Destination::Snowflake(Box::new(snowflake(project, connection, (name, target))?))
        }
        Some(connection @ ConnectionConfig::Databricks { .. }) => Destination::Databricks(
            Box::new(connect_databricks(connection, target.database.as_deref())?),
        ),
        Some(connection @ ConnectionConfig::BigQuery { .. }) => Destination::BigQuery(Box::new(
            connect_bigquery(connection, target.database.as_deref())?,
        )),
        Some(ConnectionConfig::Postgres { .. }) => Destination::Postgres(Box::new(open_postgres(
            project,
            &target.connection,
            target.database.as_deref(),
        )?)),
        Some(connection @ ConnectionConfig::ClickHouse { .. }) => {
            Destination::ClickHouse(Box::new(connect_clickhouse(connection)?))
        }
        Some(
            connection @ (ConnectionConfig::S3 { .. }
            | ConnectionConfig::Gcs { .. }
            | ConnectionConfig::Filesystem { .. }),
        ) => files(connection, target).ok_or_else(|| {
            LoaderError::Invalid(format!("target {name:?}: its connection holds no files"))
        })?,
        Some(other) => {
            return Err(LoaderError::Invalid(format!(
                "target {name:?}: {} destinations are not supported yet",
                other.kind()
            )));
        }
        None => {
            return Err(LoaderError::Invalid(format!(
                "target {name:?}: connection {:?} does not exist",
                target.connection
            )));
        }
    };
    Ok(destination)
}

/// The files destination of `target`, from its `s3`, `gcs` or `filesystem` connection (the only kinds it is called for).
fn files(
    connection: &ConnectionConfig,
    target: &crate::project::models::TargetConfig,
) -> Option<Destination> {
    let store = connection_store(connection)?;
    Some(Destination::Files(Box::new(FilesDestination {
        connection: target.connection.clone(),
        store,
        max_footer_reads: target.footer_read_limit(),
        encoding: target.output_encoding(),
    })))
}

/// The Snowflake destination of target `name`, from its `snowflake` connection.
fn snowflake(
    project: &ProjectConfig,
    connection: &ConnectionConfig,
    (name, target): (&str, &TargetConfig),
) -> Result<crate::adapters::snowflake::models::SnowflakeDestination, LoaderError> {
    let ConnectionConfig::Snowflake {
        account,
        user,
        role,
        warehouse,
        database,
        base_url,
        load_method,
        file_stage: file_stage_config,
        ..
    } = connection
    else {
        return Err(LoaderError::Invalid(format!(
            "target {name:?}: its connection is not a Snowflake one"
        )));
    };
    let load_method = load_method.as_deref().ok_or_else(|| {
        LoaderError::Invalid(format!(
            "target {name:?}: its connection has no load_method"
        ))
    })?;
    let database: String = target
        .database
        .clone()
        .or_else(|| database.clone())
        .ok_or_else(|| {
            LoaderError::Invalid(format!(
                "target {name:?} loads into Snowflake: name the database, in the target or its connection"
            ))
        })?;
    let home = TableName {
        database: Some(database.clone()),
        schema: target.loader_schema.clone().unwrap_or_default(),
        table: String::new(),
    };
    let file_stage = file_stage(
        project,
        file_stage_config.as_ref(),
        (
            home.clone(),
            &format!("[connections.{}] file_stage", target.connection),
        ),
    )
    .map_err(LoaderError::Invalid)?;
    Ok(connect_snowflake(SnowflakeAccount {
        account: account.clone(),
        user: user.clone(),
        auth: snowflake_auth(connection)
            .map_err(|problem| LoaderError::Invalid(format!("target {name:?}: {problem}")))?,
        role: role.clone(),
        warehouse: warehouse.clone(),
        database: database.clone(),
        base_url: base_url.clone(),
        session: snowflake_settings(connection)
            .map_err(|problem| LoaderError::Invalid(format!("target {name:?}: {problem}")))?,
        stage: forced_stage(
            load_method,
            home,
            snowflake_stage_location(
                project,
                &format!("[connections.{}] load_method", target.connection),
                load_method,
            )
            .map_err(LoaderError::Invalid)?,
        )
        .map_err(LoaderError::Invalid)?,
        file_stage,
    })?)
}
