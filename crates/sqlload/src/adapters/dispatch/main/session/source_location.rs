//! The location a `session` source on a caller's BigQuery session lists datasets in.

use crate::adapters::session::models::SessionDestination;

/// The `location` the options of `session`'s connection name, where an `include` pattern whose dataset is a glob lists datasets; `None` when they name none. The options were parsed as [`BigQuerySessionOptions`](crate::adapters::session::models::BigQuerySessionOptions) when the session connected, so a `location` is text.
pub fn source_location(session: &SessionDestination) -> Option<String> {
    session
        .connection
        .options
        .get("location")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}
