//! OAuth client credentials: an access token for a client, kept until shortly before it expires.

use std::net::IpAddr;

use crate::auth::_helpers::oauth::{now_secs, renew_after};
use crate::auth::constants::{LOCALHOST, SECURE_SCHEME};
use crate::auth::models::{ClientCredentials, Secret};
use crate::http::errors::ApiError;

/// `url`, refused unless it is https or on this machine, so the client secret sent to it never crosses the network in clear text.
pub(crate) fn checked_token_url(url: String) -> Result<String, ApiError> {
    let parsed = match reqwest::Url::parse(&url) {
        Ok(parsed) => parsed,
        Err(error) => {
            return Err(ApiError::Auth(format!(
                "the OAuth token endpoint {url:?} is not a web address: {error}"
            )));
        }
    };
    let host = parsed
        .host_str()
        .unwrap_or_default()
        .trim_start_matches('[')
        .trim_end_matches(']');
    let on_this_machine = match host.parse::<IpAddr>() {
        Ok(address) => address.is_loopback(),
        Err(_) => host.eq_ignore_ascii_case(LOCALHOST),
    };
    match parsed.scheme() == SECURE_SCHEME || on_this_machine {
        true => Ok(url),
        false => Err(ApiError::Auth(format!(
            "the OAuth token endpoint {url} must be https, as the client secret is sent to it"
        ))),
    }
}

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
