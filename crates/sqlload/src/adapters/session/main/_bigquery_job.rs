//! Run a BigQuery job on the caller's session.

use serde_json::Value;

use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Run the BigQuery job `job` on the destination's session and return its final resource.
pub(in crate::adapters) async fn bigquery_job(
    destination: &SessionDestination,
    job: Value,
) -> Result<Value, LoaderError> {
    tracing::debug!(%job, "running a BigQuery job on the caller's session");
    on_session(destination, move |session| session.bigquery_job(&job)).await
}
