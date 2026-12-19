//! Run a `session` source's BigQuery job on the caller's session.

use serde_json::Value;

use crate::adapters::session::main::_bigquery_job::bigquery_job;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// The final resource of BigQuery job `job` run on `session`, such as a dry run describing a query table's columns.
pub async fn source_bigquery_job(
    session: &SessionDestination,
    job: Value,
) -> Result<Value, LoaderError> {
    bigquery_job(session, job).await
}
