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
use sqlload_auth::snowflake_session::models::DriverSession;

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

fn rows(columns: &[&str], rows: &[&[Option<&str>]]) -> SqlRows {
    SqlRows {
        columns: columns.iter().map(|column| (*column).to_owned()).collect(),
        rows: rows
            .iter()
            .map(|row| row.iter().map(|cell| cell.map(str::to_owned)).collect())
            .collect(),
    }
}

#[test]
fn given_a_password_sign_in_when_running_statements_then_they_run_one_by_one_in_the_driver_session_and_return_every_row()
 {
    let seen: Seen = Arc::default();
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
            };
            let http = build_http_client(&ConnectionCounter::default()).expect("client");
            let auth = Arc::new(Authenticator::from_config(&config).expect("authenticator"));
            let driver = Arc::new(DriverSession::new(http.clone(), auth.clone(), &config));
            let client = SqlClient::new(http, auth, &config)
                .in_utc()
                .with_timeout(0)
                .with_driver(driver);
            (
                execute_sql(&client, "SELECT N, S FROM T")
                    .await
                    .map_err(|error| error.to_string()),
                execute_script_rows(&client, &["SELECT 'x'".to_owned(), "SELECT 'y'".to_owned()])
                    .await
                    .map_err(|error| error.to_string()),
            )
        });
    assert_eq!(
        single,
        Ok(rows(
            &["N", "S"],
            &[
                &[Some("1"), Some("a")],
                &[Some("2"), None],
                &[Some("3"), Some("c")]
            ]
        )),
        "the inline row, then the encrypted chunk's"
    );
    assert_eq!(
        script,
        Ok(vec![
            rows(
                &["A", "B"],
                &[&[Some("x"), Some("true")], &[None, Some("false")]]
            ),
            rows(
                &["A", "B"],
                &[&[Some("y"), Some("true")], &[None, Some("false")]]
            ),
        ]),
        "each statement of a script in its own request, booleans as the SQL API writes them"
    );
    let seen = seen.lock().expect("seen").clone();
    let paths: Vec<&str> = seen.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "POST /session/v1/login-request",
            "POST /queries/v1/query-request",
            "GET /chunk/1",
            "POST /queries/v1/query-request",
            "POST /queries/v1/query-request",
        ],
        "one login, and never the SQL API"
    );
    assert_eq!(
        seen[1].1,
        json!({"PYTHON_CONNECTOR_QUERY_RESULT_FORMAT": "JSON", "STATEMENT_TIMEOUT_IN_SECONDS": 0, "TIMEZONE": "UTC"})
    );
    assert!(
        seen.iter()
            .all(|(_, parameters)| parameters["MULTI_STATEMENT_COUNT"].is_null()),
        "Snowflake refuses multi-statement requests from this session"
    );
}
