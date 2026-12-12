//! Parse the options a caller passes with its session.

use crate::adapters::session::models::SessionConnection;
use crate::loader::errors::LoaderError;

/// `connection`'s options parsed for its kind, or why it cannot take them.
pub(crate) fn parsed<T: serde::de::DeserializeOwned>(
    connection: &SessionConnection,
) -> Result<T, LoaderError> {
    serde_json::from_value(serde_json::Value::Object(connection.options.clone()))
        .map_err(|error| refused(connection, &error.to_string()))
}

/// The error for a key `connection` cannot honour, with why.
pub(crate) fn refused(connection: &SessionConnection, reason: &str) -> LoaderError {
    LoaderError::Invalid(format!(
        "a caller's {} session cannot take its options: {reason}",
        connection.kind()
    ))
}

/// Drop the `default` serde gives the Databricks session's `volume` from its schema: the session refuses a load without one, so the schema requires it.
pub(crate) fn without_volume_default(schema: &mut schemars::Schema) {
    if let Some(volume) = schema
        .get_mut("properties")
        .and_then(|properties| properties.get_mut("volume"))
        .and_then(serde_json::Value::as_object_mut)
    {
        volume.remove("default");
    }
}
