//! A Sheets API client for a connection's service-account key, or the credentials file `GOOGLE_APPLICATION_CREDENTIALS` names.

use crate::sheets_source::_helpers::keys::{environment_sheets_credentials, key_text};
use crate::sheets_source::constants::{BASE_URL, CREDENTIALS_VARIABLE, SERVICE_ACCOUNT_TYPE};
use crate::sheets_source::models::{KeySource, SheetsClient, SheetsCredential};
use sqlload_auth::auth::models::Secret;
use sqlload_auth::google_identity::main::environment_credentials::environment_credentials;
use sqlload_auth::http::errors::ApiError;

/// A client reading as the service account of the key `source` gives, or as whoever the file `GOOGLE_APPLICATION_CREDENTIALS` names signs in (as BigQuery reads it), against `base_url` (the public API when `None`); nothing is sent until the first read.
pub fn sheets_client(
    http: reqwest::Client,
    source: &KeySource,
    base_url: Option<&str>,
) -> Result<SheetsClient, ApiError> {
    let credentials = match source {
        KeySource::Environment => environment_sheets_credentials()?,
        _ => {
            let text = key_text(source)?;
            let parsed: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
                ApiError::Auth(format!(
                    "the service-account key is not a key file's JSON: {error}"
                ))
            })?;
            if let Some(kind) = parsed["type"]
                .as_str()
                .filter(|kind| *kind != SERVICE_ACCOUNT_TYPE)
            {
                return Err(ApiError::Auth(format!(
                    "the key is a {kind:?} credential; a google_sheets connection's key is a service-account key, and other credentials files go in the file {CREDENTIALS_VARIABLE} names"
                )));
            }
            environment_credentials(Some(&Secret(text)), None).map_err(ApiError::Auth)?
        }
    };
    Ok(SheetsClient {
        http,
        base_url: base_url
            .unwrap_or(BASE_URL)
            .trim_end_matches('/')
            .to_owned(),
        credential: SheetsCredential::Google(Box::new(credentials)),
        token: std::sync::Arc::default(),
    })
}
