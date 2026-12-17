use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::sql_api::main::execute_script_rows::execute_script_rows;
use crate::sql_api::main::execute_sql::execute_sql;
use crate::sql_api::models::{SqlClient, SqlRows};
use sqlload_auth::auth::models::{AuthConfig, Authenticator, Secret, SnowflakeConfig};
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;
use sqlload_auth::snowflake_session::main::driver_session::driver_session;

/// Every request the fake saw: method and path, and a query-request's `parameters`.
type Seen = Arc<Mutex<Vec<(String, Value)>>>;

/// A Snowflake that answers the driver protocol only: a one-statement query returns one row inline and two in a chunk encrypted with key `k`; a script's statements return `x` and `y`.
async fn fake(
    State(seen): State<Seen>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    let request: Value = serde_json::from_str(&body).unwrap_or_default();
    let path = uri.path().to_owned();
    if let Ok(mut seen) = seen.lock() {
        seen.push((format!("{method} {path}"), request["parameters"].clone()));
    }
    let host = headers
        .get("host")
        .and_then(|host| host.to_str().ok())
        .unwrap_or_default();
    let answer = match path.as_str() {
        "/session/v1/login-request" => {
            json!({"success": true, "data": {"token": "session", "masterToken": "master", "validityInSeconds": 3600}})
        }
        "/queries/v1/query-request"
            if request["sqlText"]
                .as_str()
                .is_some_and(|text| text.starts_with("SELECT '")) =>
        {
            let value: String = request["sqlText"]
                .as_str()
                .unwrap_or_default()
                .chars()
                .nth(8)
                .map(String::from)
                .unwrap_or_default();
            json!({"success": true, "data": {
                "rowtype": [{"name": "A", "type": "text"}, {"name": "B", "type": "boolean"}],
                "rowset": [[value, "1"], [null, "0"]],
            }})
        }
        "/queries/v1/query-request" => json!({"success": true, "data": {
            "rowtype": [{"name": "N"}, {"name": "S"}],
            "rowset": [["1", "a"]],
            "qrmk": "k",
            "chunks": [{"url": format!("http://{host}/chunk/1"), "rowCount": 2}],
        }}),
        "/chunk/1"
            if headers
                .get("x-amz-server-side-encryption-customer-key")
                .is_some_and(|key| key == "k") =>
        {
            return "[\"2\",null],[\"3\",\"c\"]".into_response();
        }
        _ => return StatusCode::FORBIDDEN.into_response(),
    };
    answer.to_string().into_response()
}

pub(crate) fn rows(columns: &[&str], rows: &[&[Option<&str>]]) -> SqlRows {
    SqlRows {
        columns: columns.iter().map(|column| (*column).to_owned()).collect(),
        rows: rows
            .iter()
            .map(|row| row.iter().map(|cell| cell.map(str::to_owned)).collect())
            .collect(),
    }
}

/// What one statement and a script gave, and every request the fake saw.
pub(crate) type DriverOutcome = (
    Result<SqlRows, String>,
    Result<Vec<SqlRows>, String>,
    Vec<(String, Value)>,
);

/// What a password sign-in's client gives for one statement and for a script of `script`, and every request the fake saw.
pub(crate) fn run_in_driver_outcome(statement: &str, script: &[&str]) -> DriverOutcome {
    let seen: Seen = Arc::default();
    let script: Vec<String> = script
        .iter()
        .map(|statement| (*statement).to_owned())
        .collect();
    let (single, script) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("port");
            let base = format!("http://{}", listener.local_addr().expect("address"));
            let router = Router::new().fallback(fake).with_state(seen.clone());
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
                session: Default::default(),
            };
            let http = build_http_client(&ConnectionCounter::default()).expect("client");
            let auth = Arc::new(Authenticator::from_config(&config).expect("authenticator"));
            let driver = Arc::new(driver_session(http.clone(), auth.clone(), &config));
            let client = SqlClient::new(http, auth, &config)
                .in_utc()
                .with_timeout(0)
                .with_driver(driver);
            (
                execute_sql(&client, statement)
                    .await
                    .map_err(|error| error.to_string()),
                execute_script_rows(&client, &script)
                    .await
                    .map_err(|error| error.to_string()),
            )
        });
    let seen = seen.lock().expect("seen").clone();
    (single, script, seen)
}
