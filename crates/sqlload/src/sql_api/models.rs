use std::sync::Arc;

use crate::sql_api::constants::STATEMENT_TIMEOUT_SECS;
use sqlload_auth::auth::main::account_url::account_url;
use sqlload_auth::auth::models::Authenticator;
use sqlload_auth::auth::models::SnowflakeConfig;
use sqlload_auth::snowflake_session::models::DriverSession;

/// A statement result: column names and every row as text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqlRows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

impl SqlRows {
    /// The index of a column, compared case-insensitively.
    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
    }

    /// The value of `name` in `row`.
    pub fn value<'a>(&self, row: &'a [Option<String>], name: &str) -> Option<&'a str> {
        let index = self.column(name)?;
        row.get(index)?.as_deref()
    }
}

/// What `/api/v2/statements` needs: the shared HTTP pool, credentials and the session context.
#[derive(Debug, Clone)]
pub struct SqlClient {
    pub(crate) http: reqwest::Client,
    pub(crate) base_url: String,
    pub(crate) auth: Arc<Authenticator>,
    pub(crate) destination: SnowflakeConfig,
    /// Run sessions in UTC, so `TIMESTAMP_TZ` values are stored with a `+00:00` offset.
    pub(crate) utc_sessions: bool,
    /// Seconds a statement may run; 0 is Snowflake's maximum.
    pub(crate) timeout_secs: u64,
    /// The session statements run in instead when the sign-in has no bearer token, such as a password.
    pub(crate) driver: Option<Arc<DriverSession>>,
}

impl SqlClient {
    pub fn new(
        http: reqwest::Client,
        auth: Arc<Authenticator>,
        destination: &SnowflakeConfig,
    ) -> Self {
        Self {
            http,
            base_url: account_url(destination),
            auth,
            destination: destination.clone(),
            utc_sessions: false,
            timeout_secs: STATEMENT_TIMEOUT_SECS,
            driver: None,
        }
    }

    /// The same client running statements in `driver` when its sign-in has no bearer token.
    pub fn with_driver(self, driver: Arc<DriverSession>) -> Self {
        Self {
            driver: Some(driver),
            ..self
        }
    }

    /// The same client letting statements run for `seconds` (0 is Snowflake's maximum).
    pub fn with_timeout(self, seconds: u64) -> Self {
        Self {
            timeout_secs: seconds,
            ..self
        }
    }

    /// The same client with every session in UTC.
    pub fn in_utc(self) -> Self {
        Self {
            utc_sessions: true,
            ..self
        }
    }
}
