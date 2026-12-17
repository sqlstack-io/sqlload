use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde_json::json;

use crate::auth::models::Secret;
use crate::clock::main::now_ms::now_ms;
use crate::databricks_token::main::databricks_access_token::databricks_access_token;
use crate::databricks_token::models::{DatabricksOauth, DatabricksSignIn};
use crate::databricks_token::tests::test_types::{AccessTokenTestCase, Issuer};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;

/// `id:secret` in HTTP basic auth.
const BASIC: &str = "Basic aWQ6c2VjcmV0";

/// Hands out `token-1`, `token-2`, ... to the client `id` with secret `secret`, each for the issuer's lifetime.
async fn token(State(issuer): State<Arc<Issuer>>, headers: HeaderMap, body: String) -> Response {
    let authorized = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        == Some(BASIC);
    let granted = authorized
        && body.contains("grant_type=client_credentials")
        && body.contains("scope=all-apis");
    let number = issuer
        .issued
        .fetch_add(usize::from(granted), Ordering::SeqCst)
        + 1;
    granted
        .then(|| json!({"access_token": format!("token-{number}"), "expires_in": issuer.lifetime_secs}))
        .map_or_else(
            || (StatusCode::UNAUTHORIZED, "invalid_client").into_response(),
            |body| {
                ([("content-type", "application/json")], body.to_string()).into_response()
            },
        )
}

/// The token, or the error's text, `test_case`'s request gets from a fresh fake, and how many tokens the fake issued.
pub(crate) fn run_case(test_case: &AccessTokenTestCase) -> Result<(String, usize), String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(async {
            let issuer = Arc::new(Issuer {
                issued: AtomicUsize::new(0),
                lifetime_secs: test_case.lifetime_secs,
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|error| error.to_string())?;
            let host = format!(
                "http://{}",
                listener.local_addr().map_err(|error| error.to_string())?
            );
            let router = Router::new()
                .route("/oidc/v1/token", post(token))
                .with_state(issuer.clone());
            tokio::spawn(async move { axum::serve(listener, router).await });
            let http = build_http_client(&ConnectionCounter::default())
                .map_err(|error| error.to_string())?;
            let kept = tokio::sync::Mutex::new(
                test_case
                    .kept
                    .map(|(token, secs)| (Secret(token.to_owned()), now_ms() + secs * 1000)),
            );
            let refused = test_case.refused.map(|token| Secret(token.to_owned()));
            let outcome = databricks_access_token(
                &http,
                (&host, &test_case.sign_in),
                &kept,
                refused.as_ref(),
            )
            .await
            .map_or_else(|error| error.to_string(), |token| token.expose().to_owned());
            Ok((outcome, issuer.issued.load(Ordering::SeqCst)))
        })
}

/// Signing in as OAuth client `id` with `secret`.
pub(crate) fn oauth(secret: &str) -> DatabricksSignIn {
    DatabricksSignIn::Oauth(DatabricksOauth {
        client_id: "id".to_owned(),
        client_secret: Secret(secret.to_owned()),
    })
}

/// Signing in with `token` as is.
pub(crate) fn given_token(token: &str) -> DatabricksSignIn {
    DatabricksSignIn::Token(Secret(token.to_owned()))
}
