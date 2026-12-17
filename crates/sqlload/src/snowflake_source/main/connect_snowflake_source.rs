//! Open a Snowflake source.

use crate::project::models::UnloadStage;
use crate::snowflake_source::_helpers::shared_session::shared_session;
use crate::snowflake_source::models::SnowflakeReader;
use crate::sql_api::models::SqlClient;
use sqlload_auth::auth::models::SnowflakeConfig;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;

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
