//! Read a BigQuery table's metadata on the caller's session.

use serde_json::Value;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// `tables.get` for `table` on the destination's session, or `None` when it does not exist.
pub(in crate::adapters) async fn bigquery_table(
    destination: &SessionDestination,
    table: TableName,
) -> Result<Option<Value>, LoaderError> {
    on_session(destination, move |session| session.bigquery_table(&table)).await
}
