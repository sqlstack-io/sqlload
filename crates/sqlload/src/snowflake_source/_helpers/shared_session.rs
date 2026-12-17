//! Driver sessions shared across a run's tables, so a password with MFA signs in once per connection.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use sqlload_auth::auth::models::{Authenticator, SnowflakeConfig};
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::snowflake_session::main::driver_session::driver_session;
use sqlload_auth::snowflake_session::models::DriverSession;

/// Driver sessions of sign-ins with no bearer token (a password), by connection, kept for the process: every table a run reads through one connection shares its session, so a password with MFA signs in once.
static SHARED_SESSIONS: LazyLock<Mutex<HashMap<String, Arc<DriverSession>>>> =
    LazyLock::new(Mutex::default);

/// The driver session for `config`: a new one, except that a password sign-in reuses its connection's.
pub(crate) fn shared_session(
    http: &reqwest::Client,
    config: &SnowflakeConfig,
) -> Result<Arc<DriverSession>, ApiError> {
    let auth = Arc::new(Authenticator::from_config(config)?);
    if auth.has_bearer() {
        return Ok(Arc::new(driver_session(http.clone(), auth, config)));
    }
    let mut sessions = SHARED_SESSIONS
        .lock()
        .map_err(|_| ApiError::Auth("the shared Snowflake sessions lock is poisoned".to_owned()))?;
    Ok(sessions
        .entry(format!("{config:?}"))
        .or_insert_with(|| Arc::new(driver_session(http.clone(), auth, config)))
        .clone())
}
