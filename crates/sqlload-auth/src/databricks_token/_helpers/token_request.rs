//! Asking a Databricks workspace for a new access token.

use crate::auth::models::Secret;
use crate::clock::main::now_ms::now_ms;
use crate::databricks_token::constants::TOKEN_PATH;
use crate::databricks_token::models::DatabricksOauth;
use crate::http::errors::ApiError;
use crate::http::main::check_response::check_response;

/// A new token for `oauth` from the workspace at `host`, and when it expires in epoch milliseconds.
pub(crate) async fn request_token(
    http: &reqwest::Client,
    host: &str,
    oauth: &DatabricksOauth,
) -> Result<(Secret, i64), ApiError> {
    let sent = http
        .post(format!("{host}{TOKEN_PATH}"))
        .basic_auth(&oauth.client_id, Some(oauth.client_secret.expose()))
        .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
        .send()
        .await?;
    let response = check_response(sent).await.map_err(|error| {
        ApiError::Auth(format!(
            "Databricks refused the OAuth client credentials: {error}"
        ))
    })?;
    let body: serde_json::Value = response.json().await?;
    let token = body["access_token"]
        .as_str()
        .ok_or_else(|| ApiError::Protocol("the token response has no access_token".to_owned()))?;
    let lifetime_ms = body["expires_in"].as_i64().unwrap_or(3600) * 1000;
    Ok((Secret(token.to_owned()), now_ms() + lifetime_ms))
}
