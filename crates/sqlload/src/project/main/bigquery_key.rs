//! The service-account key a BigQuery connection signs in with.

use std::path::Path;

use sqlload_auth::auth::models::Secret;

/// The key's JSON text: `service_account_key` itself, else the file `credentials_path` names; `None` when the connection sets neither, so Google's application default credentials sign in.
pub fn bigquery_key(
    service_account_key: Option<&Secret>,
    credentials_path: Option<&Path>,
) -> Result<Option<Secret>, String> {
    match (service_account_key, credentials_path) {
        (Some(key), _) => Ok(Some(key.clone())),
        (None, Some(path)) => std::fs::read_to_string(path)
            .map(|text| Some(Secret(text)))
            .map_err(|error| {
                format!(
                    "credentials_path {}: cannot read the key file: {error}",
                    path.display()
                )
            }),
        (None, None) => Ok(None),
    }
}
