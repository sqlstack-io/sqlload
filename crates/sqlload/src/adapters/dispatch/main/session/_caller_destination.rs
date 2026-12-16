//! The destination a caller's session reaches.

use crate::adapters::bigquery::models::{BigQueryDestination, BigQueryLink};
use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseLink};
use crate::adapters::databricks::main::session::_connect_caller::connect_caller;
use crate::adapters::snowflake::main::session::_connect_caller::connect_caller as connect_snowflake_caller;

use crate::adapters::dispatch::models::Destination;
use crate::adapters::duckdb::main::_connect_caller::connect_caller as connect_duckdb_caller;
use crate::adapters::postgres::models::{PostgresDestination, PostgresLink};
use crate::adapters::session::main::_query_rows::query_rows;
use crate::adapters::session::models::{Primitive, SessionDestination};
use crate::column_types::models::Warehouse;
use crate::loader::errors::LoaderError;
use crate::project::models::ProjectConfig;

/// The warehouse's own destination, reached through the caller's `session`. A ClickHouse session must take rows as an `INSERT`'s input, and a Postgres one a `COPY FROM STDIN`'s; a BigQuery session must load Parquet files and run BigQuery jobs; a Databricks session must name its staging volume, run its files' statements and name a result's columns; a DuckDB or MotherDuck session inserts each batch from a Parquet file on this machine, with no memory budget of SQLLoad's.
pub(in crate::adapters) async fn caller_destination(
    project: &ProjectConfig,
    session: SessionDestination,
    schema: &str,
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
        Warehouse::DuckDb => Ok(Destination::DuckDb(connect_duckdb_caller(session)?)),
        Warehouse::BigQuery => bigquery_destination(session).await,
        Warehouse::Snowflake => Ok(Destination::Snowflake(Box::new(connect_snowflake_caller(
            project, session, schema,
        )?))),
        Warehouse::Databricks => Ok(Destination::Databricks(Box::new(connect_caller(session)?))),
        Warehouse::Postgres => match session.connection.caller.supports(Primitive::CopyIn) {
            true => Ok(Destination::Postgres(Box::new(PostgresDestination {
                ddl: session.ddl.clone(),
                link: PostgresLink::Caller(Box::new(session)),
            }))),
            false => Err(LoaderError::Invalid(
                "a caller's Postgres session must implement copy_in, which sends rows as a COPY FROM STDIN's input".to_owned(),
            )),
        },
        Warehouse::Parquet => Err(LoaderError::Invalid(
            "a caller's session loads into a warehouse; files targets write through SQLLoad's own connections".to_owned(),
        )),
    }
}

/// BigQuery's own destination through the caller's `session`, loading into the session's database, else its current project; refused unless the session loads Parquet files and runs BigQuery jobs and metadata reads.
async fn bigquery_destination(session: SessionDestination) -> Result<Destination, LoaderError> {
    let caller = &session.connection.caller;
    if !(caller.supports(Primitive::LoadParquet) && caller.supports(Primitive::BigQueryApi)) {
        return Err(LoaderError::Invalid(
            "a caller's BigQuery session must implement load_parquet, bigquery_job and bigquery_table".to_owned(),
        ));
    }
    let project = match &session.database {
        Some(project) => project.clone(),
        None => query_rows(&session, "SELECT @@project_id".to_owned())
            .await?
            .first()
            .and_then(|row| row.first().cloned().flatten())
            .ok_or_else(|| {
                LoaderError::Invalid("the caller's BigQuery session names no project".to_owned())
            })?,
    };
    Ok(Destination::BigQuery(Box::new(BigQueryDestination {
        project,
        ddl: session.ddl.clone(),
        link: BigQueryLink::Caller(Box::new(session)),
    })))
}
