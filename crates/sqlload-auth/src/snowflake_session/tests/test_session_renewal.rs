use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Uri, header};
use serde_json::{Value, json};

use crate::auth::models::{AuthConfig, Authenticator, Secret, SnowflakeConfig};
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;
use crate::snowflake_session::models::DriverSession;

/// What the fake saw: each request's path and the session token it sent.
#[derive(Default)]
struct Fake {
    requests: Vec<String>,
    sessions: usize,
    /// Answer the next result poll with an expired session.
    expire_poll: bool,
}

type Shared = Arc<Mutex<Fake>>;

/// Sessions last one second; a query of `SLOW` runs until polled, `SHORT` reports more rows than it sends, and `COPY` (DML) reports the rows it unloaded.
async fn fake(State(state): State<Shared>, uri: Uri, headers: HeaderMap, body: String) -> String {
    let body: Value = serde_json::from_str(&body).unwrap_or_default();
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .trim_start_matches("Snowflake Token=\"")
        .trim_end_matches('"')
        .to_owned();
    let Ok(mut fake) = state.lock() else {
        return String::new();
    };
    fake.requests.push(format!("{} {token}", uri.path()));
    let answer = match uri.path() {
        "/session/v1/login-request" => {
            fake.sessions += 1;
            json!({"success": true, "data": {"token": format!("session-{}", fake.sessions), "masterToken": "master", "validityInSeconds": 1}})
        }
        "/session/token-request" if token == "master" => {
            fake.sessions += 1;
            json!({"success": true, "data": {"sessionToken": format!("session-{}", fake.sessions), "validityInSecondsST": 1}})
        }
        "/queries/v1/query-request" if body["sqlText"] == "SLOW" => {
            fake.expire_poll = true;
            json!({"success": true, "code": "333334", "data": {"getResultUrl": "/queries/q/result"}})
        }
        "/queries/v1/query-request" if body["sqlText"] == "COPY" => {
            json!({"success": true, "data": {"total": 5, "statementTypeId": 12544, "rowset": [["5"]]}})
        }
        "/queries/v1/query-request" if body["sqlText"] == "SHORT" => {
            json!({"success": true, "data": {"total": 3, "rowset": [["1"]]}})
        }
        "/queries/v1/query-request" => {
            json!({"success": true, "data": {"total": 1, "rowset": [["1"]]}})
        }
        "/queries/q/result" if fake.expire_poll => {
            fake.expire_poll = false;
            json!({"success": false, "code": "390112", "message": "Your session has expired."})
        }
        "/queries/q/result" => json!({"success": true, "data": {"total": 1, "rowset": [["1"]]}}),
        _ => json!({"success": false, "code": "390101", "message": "no"}),
    };
    answer.to_string()
}

#[test]
fn given_a_long_lived_session_when_its_token_is_due_or_expires_mid_poll_then_it_renews_without_logging_in_again()
 {
    let fake_state: Shared = Arc::default();
    let outcome = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("port");
            let base = format!("http://{}", listener.local_addr().expect("address"));
            let router = Router::new().fallback(fake).with_state(fake_state.clone());
            tokio::spawn(async move { axum::serve(listener, router).await });
            let config = SnowflakeConfig {
                account: "acct".to_owned(),
                user: "reader".to_owned(),
                auth: AuthConfig::Password {
                    password: Secret("pw".to_owned()),
                    passcode: None,
                    passcode_in_password: false,
                    cache_mfa_token: false,
                },
                role: None,
                warehouse: None,
                database: "RAW".to_owned(),
                schema: "PUBLIC".to_owned(),
                base_url: Some(base),
            };
            let http = build_http_client(&ConnectionCounter::default()).expect("client");
            let auth = Arc::new(Authenticator::from_config(&config).expect("authenticator"));
            let session = DriverSession::new(http, auth, &config);
            session
                .run("FIRST")
                .await
                .map_err(|error| error.to_string())?;
            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
            session
                .run("DUE")
                .await
                .map_err(|error| error.to_string())?;
            session
                .run("SLOW")
                .await
                .map_err(|error| error.to_string())?;
            let copy = session
                .query("COPY")
                .await
                .map_err(|error| error.to_string())?;
            session
                .result_rows(&copy)
                .await
                .map_err(|error| error.to_string())?;
            let short = session
                .query("SHORT")
                .await
                .map_err(|error| error.to_string())?;
            Ok::<_, String>(
                session
                    .result_rows(&short)
                    .await
                    .err()
                    .map(|error| error.to_string()),
            )
        });
    assert_eq!(
        outcome,
        Ok(Some(
            "unexpected response: the result has 1 rows of the 3 Snowflake reported".to_owned()
        )),
        "a result shorter than Snowflake reported is refused"
    );
    let requests = fake_state.lock().expect("fake").requests.clone();
    assert_eq!(
        requests,
        [
            "/session/v1/login-request ",
            "/queries/v1/query-request session-1",
            "/session/token-request master",
            "/queries/v1/query-request session-2",
            "/queries/v1/query-request session-2",
            "/queries/q/result session-2",
            "/session/token-request master",
            "/queries/q/result session-3",
            "/queries/v1/query-request session-3",
            "/queries/v1/query-request session-3",
        ],
        "one login: a due token renews with the master token, and so does one that expires while polling"
    );
}
