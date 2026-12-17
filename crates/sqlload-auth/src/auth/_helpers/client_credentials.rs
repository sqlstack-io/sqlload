//! OAuth client credentials: an access token for a client, kept until shortly before it expires.

use crate::auth::_helpers::oauth::{now_secs, renew_after};
use crate::auth::models::{ClientCredentials, Secret};
use crate::http::errors::ApiError;

/// An access token for `client`: the one in `cached` while it is fresh, else a new one from the token endpoint, cached in its place.
pub(crate) async fn client_credentials_token(
    client: &ClientCredentials,
    cached: &tokio::sync::Mutex<Option<(Secret, u64)>>,
) -> Result<String, ApiError> {
    let mut cached = cached.lock().await;
    let now = now_secs();
    if let Some((token, renew)) = cached.as_ref()
        && *renew > now
    {
        return Ok(token.expose().to_owned());
    }
    let mut form: Vec<(&str, &str)> = vec![("grant_type", "client_credentials")];
    if let Some(scope) = &client.scope {
        form.push(("scope", scope));
    }
    let response = client
        .http
        .post(&client.token_url)
        .basic_auth(&client.client_id, Some(client.client_secret.expose()))
        .form(&form)
        .send()
        .await?;
    let status = response.status();
    let text = response.text().await?;
    let body: serde_json::Value = serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);
    if !status.is_success() {
        return Err(ApiError::Auth(format!(
            "the OAuth token endpoint {} refused client {}: {} {}",
            client.token_url,
            client.client_id,
            body["error"].as_str().unwrap_or(status.as_str()),
            body["error_description"]
                .as_str()
                .or(body["message"].as_str())
                .unwrap_or_default()
        )));
    }
    let token = body["access_token"].as_str().ok_or_else(|| {
        ApiError::Auth(format!(
            "the OAuth token endpoint {} sent no access_token",
            client.token_url
        ))
    })?;
    *cached = Some((
        Secret(token.to_owned()),
        renew_after(now, body["expires_in"].as_u64()),
    ));
    Ok(token.to_owned())
}
