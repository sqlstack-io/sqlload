//! Run statements, queries, jobs and metadata reads over whichever link reaches BigQuery.

use serde_json::Value;

use crate::adapters::bigquery::models::{BigQueryDestination, BigQueryLink};
use crate::adapters::contract::models::TableName;
use crate::adapters::session::errors::SessionErrorKind;
use crate::adapters::session::main::_bigquery_job::bigquery_job;
use crate::adapters::session::main::_bigquery_table::bigquery_table;
use crate::adapters::session::main::_execute_statement::execute_statement;
use crate::adapters::session::main::_query_rows::query_rows;
use crate::bigquery_api::constants::NOT_FOUND;
use crate::bigquery_api::main::catalog::table_metadata::table_metadata;
use crate::bigquery_api::main::jobs::load_job::load_job;
use crate::bigquery_api::main::jobs::query_schema::query_schema;
use crate::bigquery_api::main::jobs::run_query::run_query;
use crate::loader::errors::LoaderError;
use sqlload_auth::http::errors::ApiError;

/// Run one statement as its own query job.
pub(crate) async fn run_statement(
    destination: &BigQueryDestination,
    statement: &str,
) -> Result<(), ApiError> {
    match &destination.link {
        BigQueryLink::Api(api) => run_query(api, statement).await.map(|_| ()),
        BigQueryLink::Caller(session) => execute_statement(session, statement.to_owned(), ())
            .await
            .map_err(caller_error),
    }
}

/// The rows `query` returns, each value as text (`None` for NULL).
pub(crate) async fn text_rows(
    destination: &BigQueryDestination,
    query: &str,
) -> Result<Vec<Vec<Option<String>>>, ApiError> {
    match &destination.link {
        BigQueryLink::Api(api) => run_query(api, query).await.map(|rows| rows.rows),
        BigQueryLink::Caller(session) => query_rows(session, query.to_owned())
            .await
            .map_err(caller_error),
    }
}

/// Run `job`, a `jobs.insert` body whose `jobReference` names its own `jobId`, and return its final resource; SQLLoad's own client runs it in its project and location, a caller's session in its own.
pub(crate) async fn run_job(
    destination: &BigQueryDestination,
    mut job: Value,
) -> Result<Value, ApiError> {
    match &destination.link {
        BigQueryLink::Api(api) => {
            job["jobReference"]["projectId"] = Value::from(api.project.clone());
            if let Some(location) = api.location() {
                job["jobReference"]["location"] = Value::from(location);
            }
            load_job(api, &job, None).await
        }
        BigQueryLink::Caller(session) => bigquery_job(session, job).await.map_err(caller_error),
    }
}

/// The schema fields of `query`'s result, with its temporary external tables `definitions`, from a dry run that reads and bills nothing.
pub(crate) async fn dry_run_fields(
    destination: &BigQueryDestination,
    query: &str,
    definitions: &Value,
) -> Result<Vec<Value>, ApiError> {
    let session = match &destination.link {
        BigQueryLink::Api(api) => return query_schema(api, query, Some(definitions)).await,
        BigQueryLink::Caller(session) => session,
    };
    let job = serde_json::json!({
        "configuration": {
            "dryRun": true,
            "query": {"query": query, "useLegacySql": false, "tableDefinitions": definitions},
        },
    });
    let resource = bigquery_job(session, job).await.map_err(caller_error)?;
    let error = &resource["status"]["errorResult"];
    if !error.is_null() {
        return Err(ApiError::Status {
            status: 400,
            code: error["reason"].as_str().unwrap_or_default().to_owned(),
            message: error["message"].as_str().unwrap_or_default().to_owned(),
        });
    }
    Ok(resource["statistics"]["query"]["schema"]["fields"]
        .as_array()
        .cloned()
        .unwrap_or_default())
}

/// `tables.get` for `table`, its project the table's own else the destination's, or `None` when it does not exist.
pub(crate) async fn table_resource(
    destination: &BigQueryDestination,
    table: &TableName,
) -> Result<Option<Value>, ApiError> {
    let project = table.database.as_deref().unwrap_or(&destination.project);
    match &destination.link {
        BigQueryLink::Api(api) => table_metadata(api, (project, &table.schema, &table.table)).await,
        BigQueryLink::Caller(session) => {
            let named = TableName {
                database: Some(project.to_owned()),
                ..table.clone()
            };
            match bigquery_table(session, named).await.map_err(caller_error) {
                Err(error) if error.status() == Some(NOT_FOUND) => Ok(None),
                found => found,
            }
        }
    }
}

/// A caller's error as BigQuery's own: not found as BigQuery's 404, which reads as no table or dataset yet, and a transient failure as a transport one, which is retried.
pub(crate) fn caller_error(error: LoaderError) -> ApiError {
    let LoaderError::Session(error) = error else {
        return ApiError::Protocol(error.to_string());
    };
    match error.kind {
        SessionErrorKind::NotFound => ApiError::Status {
            status: NOT_FOUND,
            code: "notFound".to_owned(),
            message: error.message,
        },
        SessionErrorKind::Transient => ApiError::Transport(error.message),
        SessionErrorKind::Failed => ApiError::Protocol(error.message),
    }
}
