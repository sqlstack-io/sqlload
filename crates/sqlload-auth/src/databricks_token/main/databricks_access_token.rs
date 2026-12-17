//! An access token for a Databricks workspace, kept until shortly before it expires.

use crate::auth::models::Secret;
use crate::clock::main::now_ms::now_ms;
use crate::databricks_token::constants::{TOKEN_PATH, TOKEN_REFRESH_MARGIN_MS};
use crate::databricks_token::models::DatabricksOauth;
use crate::http::errors::ApiError;
use crate::http::main::check_response::check_response;

/// A token for `oauth` on the workspace at `host`: the one `kept`, or a new one when it is missing, near its expiry, or the one the server `refused`; a request refused with a token another request has already replaced gets the replacement.
pub async fn databricks_access_token(
    http: &reqwest::Client,
    (host, oauth): (&str, &DatabricksOauth),
    kept: &tokio::sync::Mutex<Option<(Secret, i64)>>,
    refused: Option<&Secret>,
) -> Result<Secret, ApiError> {
    let mut kept = kept.lock().await;
    if let Some((token, expires_ms)) = kept.as_ref()
        && refused.is_none_or(|refused| refused.expose() != token.expose())
        && now_ms() + TOKEN_REFRESH_MARGIN_MS < *expires_ms
    {
        return Ok(token.clone());
    }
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
    let token = Secret(token.to_owned());
    *kept = Some((token.clone(), now_ms() + lifetime_ms));
    Ok(token)
}
