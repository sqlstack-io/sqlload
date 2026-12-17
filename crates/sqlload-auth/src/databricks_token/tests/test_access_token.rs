use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde_json::json;

use crate::auth::models::Secret;
use crate::databricks_token::main::databricks_access_token::databricks_access_token;
use crate::databricks_token::models::DatabricksOauth;
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;

/// `id:secret` in HTTP basic auth.
const BASIC: &str = "Basic aWQ6c2VjcmV0";

/// The fake's tokens issued so far, and the lifetime in seconds it gives the next one.
#[derive(Default)]
struct Issuer {
    issued: AtomicUsize,
    lifetime: AtomicI64,
}

/// Hands out `token-1`, `token-2`, ... to the right client, each for the issuer's lifetime.
async fn token(State(issuer): State<Arc<Issuer>>, headers: HeaderMap, body: String) -> Response {
    let authorized = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        == Some(BASIC);
    if !authorized
        || !body.contains("grant_type=client_credentials")
        || !body.contains("scope=all-apis")
    {
        return (StatusCode::UNAUTHORIZED, "invalid_client").into_response();
    }
    let number = issuer.issued.fetch_add(1, Ordering::SeqCst) + 1;
    (
        [("content-type", "application/json")],
        json!({"access_token": format!("token-{number}"), "expires_in": issuer.lifetime.load(Ordering::SeqCst)}).to_string(),
    )
        .into_response()
}

#[test]
fn given_oauth_credentials_when_asking_for_tokens_then_one_is_kept_until_the_server_refuses_it()
-> Result<(), String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(async {
            let issuer = Arc::new(Issuer {
                lifetime: AtomicI64::new(3600),
                ..Issuer::default()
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
            let oauth = DatabricksOauth {
                client_id: "id".to_owned(),
                client_secret: Secret("secret".to_owned()),
            };
            let kept = tokio::sync::Mutex::new(None);
            let ask = |refused: Option<Secret>| {
                let (http, oauth, kept, host) = (&http, &oauth, &kept, &host);
                async move {
                    databricks_access_token(http, (host, oauth), kept, refused.as_ref())
                        .await
                        .map(|token| token.expose().to_owned())
                        .map_err(|error| error.to_string())
                }
            };
            assert_eq!(
                ask(None).await?,
                "token-1",
                "the first request fetches a token"
            );
            assert_eq!(ask(None).await?, "token-1", "a fresh token is kept");
            assert_eq!(
                ask(Some(Secret("token-0".to_owned()))).await?,
                "token-1",
                "a refusal of a token already replaced gets the kept one"
            );
            assert_eq!(
                ask(Some(Secret("token-1".to_owned()))).await?,
                "token-2",
                "a refusal of the kept token fetches a new one"
            );
            assert_eq!(
                issuer.issued.load(Ordering::SeqCst),
                2,
                "only two tokens were fetched"
            );
            issuer.lifetime.store(60, Ordering::SeqCst);
            assert_eq!(
                ask(Some(Secret("token-2".to_owned()))).await?,
                "token-3",
                "a refused token is replaced, this time by one that expires within the refresh margin"
            );
            assert_eq!(
                ask(None).await?,
                "token-4",
                "a token within two minutes of its expiry is not kept"
            );
            let wrong = DatabricksOauth {
                client_id: "id".to_owned(),
                client_secret: Secret("wrong".to_owned()),
            };
            let refused = databricks_access_token(
                &http,
                (&host, &wrong),
                &tokio::sync::Mutex::new(None),
                None,
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string());
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|error| error
                        .starts_with("Databricks refused the OAuth client credentials")),
                "wrong credentials are refused by name: {refused:?}"
            );
            Ok(())
        })
}
