//! One `INSERT ... SELECT` BigQuery runs as a query job, counting the rows it inserted.

use serde_json::{Value, json};

use crate::adapters::bigquery::_helpers::session::link::run_job;
use crate::adapters::bigquery::models::BigQueryDestination;
use crate::loader::errors::LoaderError;

/// Run `query` as one query job, with its temporary external tables `definitions` when it reads files: the rows it inserted. A job BigQuery fails, or whose count is not a number, fails the batch; `what` names what the job loads in the error.
pub(in crate::adapters::bigquery) async fn insert_job(
    destination: &BigQueryDestination,
    query: &str,
    definitions: Option<Value>,
    what: &str,
) -> Result<u64, LoaderError> {
    let mut configuration = json!({"query": query, "useLegacySql": false});
    if let Some(definitions) = definitions {
        configuration["tableDefinitions"] = definitions;
    }
    let job = json!({
        "jobReference": {
            "jobId": format!("sqlload_insert_{}", uuid::Uuid::new_v4().simple()),
        },
        "configuration": {"query": configuration},
    });
    let resource = run_job(destination, job).await?;
    let error = &resource["status"]["errorResult"];
    if !error.is_null() {
        return Err(LoaderError::Invalid(format!(
            "BigQuery could not load {what}: {}: {}",
            error["reason"].as_str().unwrap_or_default(),
            error["message"].as_str().unwrap_or_default()
        )));
    }
    let affected = resource["statistics"]["query"]["numDmlAffectedRows"]
        .as_str()
        .unwrap_or_default();
    affected.parse().map_err(|_| {
        LoaderError::Invalid(format!(
            "BigQuery's query job reported {affected:?} inserted rows, not a count; the batch is not committed"
        ))
    })
}
