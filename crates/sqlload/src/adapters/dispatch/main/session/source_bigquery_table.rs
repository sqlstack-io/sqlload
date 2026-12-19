//! Read a `session` source's BigQuery table metadata on the caller's session.

use serde_json::Value;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::errors::SessionErrorKind;
use crate::adapters::session::main::_bigquery_table::bigquery_table;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// `tables.get` for `table` on `session`, or `None` when it, or its dataset, no longer exists.
pub async fn source_bigquery_table(
    session: &SessionDestination,
    table: TableName,
) -> Result<Option<Value>, LoaderError> {
    match bigquery_table(session, table).await {
        Err(LoaderError::Session(error)) if error.kind == SessionErrorKind::NotFound => Ok(None),
        found => found,
    }
}
