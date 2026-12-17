//! Open a Snowflake source.

use std::sync::Arc;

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
    let auth = Arc::new(Authenticator::from_config(&config)?);
    let driver = Arc::new(DriverSession::new(http.clone(), auth.clone(), &config));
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
