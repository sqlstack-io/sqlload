//! An access token for a Databricks workspace, kept until shortly before it expires.

use crate::auth::models::Secret;
use crate::clock::main::now_ms::now_ms;
use crate::databricks_token::_helpers::token_request::request_token;
use crate::databricks_token::constants::TOKEN_REFRESH_MARGIN_MS;
use crate::databricks_token::models::DatabricksSignIn;
use crate::http::errors::ApiError;

/// A token for `sign_in` on the workspace at `host`. A token given as is is used until the server `refused` it, which fails. An OAuth client's is the one `kept`, or a new one when it is missing, near its expiry, or the one the server `refused`; a request refused with a token another request has already replaced gets the replacement.
pub async fn databricks_access_token(
    http: &reqwest::Client,
    (host, sign_in): (&str, &DatabricksSignIn),
    kept: &tokio::sync::Mutex<Option<(Secret, i64)>>,
    refused: Option<&Secret>,
) -> Result<Secret, ApiError> {
    let oauth = match sign_in {
        DatabricksSignIn::Token(token)
            if refused.is_some_and(|refused| refused.expose() == token.expose()) =>
        {
            return Err(ApiError::Auth(
                "Databricks refused the connection's token: it may have expired or been revoked; create a new one".to_owned(),
            ));
        }
        DatabricksSignIn::Token(token) => return Ok(token.clone()),
        DatabricksSignIn::Oauth(oauth) => oauth,
    };
    let mut kept = kept.lock().await;
    if let Some((token, expires_ms)) = kept.as_ref()
        && refused.is_none_or(|refused| refused.expose() != token.expose())
        && now_ms() + TOKEN_REFRESH_MARGIN_MS < *expires_ms
    {
        return Ok(token.clone());
    }
    let (token, expires_ms) = request_token(http, host, oauth).await?;
    *kept = Some((token.clone(), expires_ms));
    Ok(token)
}
