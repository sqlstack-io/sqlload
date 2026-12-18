//! Authorized requests, with the client's token kept until shortly before it expires.

use crate::databricks_api::constants::{FORBIDDEN, INVALID_TOKEN_MESSAGE, UNAUTHORIZED};
use crate::databricks_api::models::DatabricksClient;
use sqlload_auth::auth::models::Secret;
use sqlload_auth::databricks_token::main::databricks_access_token::databricks_access_token;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::check_response::check_response;
use sqlload_auth::http::models::RetryPolicy;

/// The client's token, or a new one when it is missing, near its expiry, or the one the server `refused`.
async fn access_token(
    client: &DatabricksClient,
    refused: Option<&Secret>,
) -> Result<Secret, ApiError> {
    databricks_access_token(
        &client.http,
        (&client.host, &client.sign_in),
        &client.token,
        refused,
    )
    .await
}

/// Whether `error` is Databricks refusing the request's token: an expired one gets 401, and one it doesn't know, as a revoked or mistyped personal access token, a 403 saying so.
pub(crate) fn refused_token(error: &ApiError) -> bool {
    match error {
        ApiError::Status {
            status, message, ..
        } => {
            *status == UNAUTHORIZED
                || (*status == FORBIDDEN && message.contains(INVALID_TOKEN_MESSAGE))
        }
        _ => false,
    }
}

/// Send the request `build` makes with a bearer token, once more with a new token if the server refused the first; a non-success answer becomes an [`ApiError`].
pub(crate) async fn send(
    client: &DatabricksClient,
    build: impl Fn(&reqwest::Client) -> reqwest::RequestBuilder,
) -> Result<reqwest::Response, ApiError> {
    let token = access_token(client, None).await?;
    let first = build(&client.http)
        .bearer_auth(token.expose())
        .send()
        .await?;
    match check_response(first).await {
        Err(error) if refused_token(&error) => {}
        answer => return answer,
    }
    let token = access_token(client, Some(&token)).await?;
    let again = build(&client.http)
        .bearer_auth(token.expose())
        .send()
        .await?;
    check_response(again).await
}

/// `GET url`, which changes nothing, so a transport failure, a 429 or a 5xx is retried with backoff.
pub(crate) async fn json_with_retries(
    client: &DatabricksClient,
    url: &str,
) -> Result<serde_json::Value, ApiError> {
    let policy = RetryPolicy::default();
    let mut attempt = 1;
    loop {
        let answer = match send(client, |http| http.get(url)).await {
            Ok(response) => response.json().await.map_err(ApiError::from),
            Err(error) => Err(error),
        };
        match answer {
            Err(error) if error.is_retryable() && attempt < policy.max_attempts => {
                tracing::debug!(%error, attempt, url, "retrying a Databricks request");
                tokio::time::sleep(policy.delay(attempt)).await;
                attempt += 1;
            }
            other => return other,
        }
    }
}
