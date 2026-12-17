//! Open a Snowflake source.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use crate::project::models::UnloadStage;
use crate::snowflake_source::models::SnowflakeReader;
use crate::sql_api::models::SqlClient;
use sqlload_auth::auth::models::Authenticator;
use sqlload_auth::auth::models::SnowflakeConfig;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;
use sqlload_auth::snowflake_session::models::DriverSession;

/// Clients for the account, database, role and warehouse in `config`, unloading to `stage` (the user stage when `None`); nothing is sent until the first statement. Sessions run in UTC and statements may run as long as Snowflake allows.
pub fn connect_snowflake_source(
    config: SnowflakeConfig,
    stage: Option<UnloadStage>,
) -> Result<SnowflakeReader, ApiError> {
    let http = build_http_client(&ConnectionCounter::default())?;
    let driver = shared_session(&http, &config)?;
    let auth = driver.auth();
    Ok(SnowflakeReader {
        sql: SqlClient::new(http.clone(), auth, &config)
            .in_utc()
            .with_timeout(0)
            .with_driver(driver.clone()),
        driver,
        http,
        stage,
    })
}

/// Driver sessions of sign-ins with no bearer token (a password), by connection, kept for the process: every table a run reads through one connection shares its session, so a password with MFA signs in once.
static SHARED_SESSIONS: LazyLock<Mutex<HashMap<String, Arc<DriverSession>>>> =
    LazyLock::new(Mutex::default);

/// The driver session for `config`: a new one, except that a password sign-in reuses its connection's.
fn shared_session(
    http: &reqwest::Client,
    config: &SnowflakeConfig,
) -> Result<Arc<DriverSession>, ApiError> {
    let auth = Arc::new(Authenticator::from_config(config)?);
    if auth.has_bearer() {
        return Ok(Arc::new(DriverSession::new(http.clone(), auth, config)));
    }
    let mut sessions = SHARED_SESSIONS
        .lock()
        .map_err(|_| ApiError::Auth("the shared Snowflake sessions lock is poisoned".to_owned()))?;
    Ok(sessions
        .entry(format!("{config:?}"))
        .or_insert_with(|| Arc::new(DriverSession::new(http.clone(), auth, config)))
        .clone())
}
