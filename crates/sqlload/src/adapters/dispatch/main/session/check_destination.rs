//! The destination check behind `debug`.

use crate::adapters::bigquery::models::BigQueryLink;
use crate::adapters::databricks::main::stage::_check_volume::check_volume;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::models::Destination;
use crate::adapters::postgres::main::session::_check_session::check_session;
use crate::adapters::snowflake::main::stage::_check_stage::check_stage;
use crate::adapters::snowflake::models::{ForcedStage, SnowflakeLink};
use crate::bigquery_api::constants::BIGQUERY_PICKED_LOCATION;
use crate::file_store::main::open_folder::open_folder;
use crate::file_store::main::probe_folder::probe_folder;
use crate::loader::errors::LoaderError;
use crate::store_paths::models::Location;

/// What an open destination connects as, or why it cannot be used.
pub async fn check_destination(destination: Destination) -> Result<String, LoaderError> {
    match destination {
        Destination::Files(files) => {
            let folder = open_folder(&Location {
                store: files.store.clone(),
                prefix: String::new(),
            })?;
            let entries = probe_folder(&folder).await?;
            Ok(format!(
                "{} lists ({entries} entries at the top)",
                folder.location
            ))
        }
        Destination::Databricks(databricks) => {
            let query = "SELECT current_user() || ' on catalog ' || current_catalog()";
            let destination = Destination::Databricks(databricks.clone());
            let answer = single_text(&destination, query.to_owned())
                .await?
                .unwrap_or_default();
            let checked = check_volume(&databricks).await?;
            Ok(format!("{answer}; {checked}"))
        }
        Destination::BigQuery(bigquery) => {
            let query = "SELECT SESSION_USER() || ' in project ' || @@project_id";
            let runs = match &bigquery.link {
                BigQueryLink::Api(api) => format!(
                    "jobs in {}",
                    api.location().unwrap_or(BIGQUERY_PICKED_LOCATION)
                ),
                BigQueryLink::Caller(session) => {
                    format!("through {}", session.connection.caller.describe())
                }
            };
            let destination = Destination::BigQuery(bigquery);
            let answer = single_text(&destination, query.to_owned())
                .await?
                .unwrap_or_default();
            Ok(format!("{answer}, {runs}"))
        }
        Destination::ClickHouse(clickhouse) => {
            let query = "SELECT currentUser() || ' on ClickHouse ' || version() || ', time zone ' || timezone()";
            let destination = Destination::ClickHouse(clickhouse);
            let answer = single_text(&destination, query.to_owned()).await?;
            Ok(answer.unwrap_or_default())
        }
        Destination::Snowflake(snowflake) => check_snowflake(snowflake).await,
        Destination::Postgres(postgres) => check_session(&postgres).await,
        destination @ Destination::DuckDb(_) => {
            let answer = single_text(&destination, version_query(&destination).to_owned()).await?;
            Ok(answer.unwrap_or_default())
        }
    }
}

/// The query naming a DuckDB destination's engine: MotherDuck's with its database.
fn version_query(destination: &Destination) -> &'static str {
    match destination {
        Destination::DuckDb(duckdb) if duckdb.motherduck => {
            "SELECT 'MotherDuck ' || current_database() || ', DuckDB ' || version()"
        }
        _ => "SELECT 'DuckDB ' || version()",
    }
}

/// What a Snowflake destination connects as, then whether each external stage it reads works: its `load_method`'s and its `file_stage`.
async fn check_snowflake(
    snowflake: Box<crate::adapters::snowflake::models::SnowflakeDestination>,
) -> Result<String, LoaderError> {
    let query = "SELECT CURRENT_USER() || ' as ' || CURRENT_ROLE() || ', warehouse ' || COALESCE(CURRENT_WAREHOUSE(), '-')";
    let destination = Destination::Snowflake(snowflake.clone());
    let answer = single_text(&destination, query.to_owned())
        .await?
        .unwrap_or_default();
    let answer = match &snowflake.link {
        SnowflakeLink::Api(api) => {
            format!("{answer}, signed in with {}", api.auth.describe())
        }
        SnowflakeLink::Caller(session) => {
            format!("{answer}, through {}", session.connection.caller.describe())
        }
    };
    let stages = [
        match &snowflake.stage {
            ForcedStage::External(stage) => Some(stage),
            _ => None,
        },
        snowflake.file_stage.as_ref(),
    ];
    let mut answer = answer;
    for stage in stages.into_iter().flatten() {
        let checked = check_stage(&snowflake, stage).await?;
        answer = format!("{answer}; {checked}");
    }
    Ok(answer)
}
