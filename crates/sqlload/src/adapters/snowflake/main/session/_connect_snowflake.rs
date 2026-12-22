//! Authenticate to Snowflake for loading.

use std::sync::Arc;

use crate::adapters::snowflake::constants::{LOADER_STATEMENT_TIMEOUT_SECS, SESSION_SCHEMA};
use crate::adapters::snowflake::models::{
    SnowflakeAccount, SnowflakeApi, SnowflakeDestination, SnowflakeLink,
};
use crate::sql_api::models::SqlClient;
use sqlload_auth::auth::models::Authenticator;
use sqlload_auth::auth::models::SnowflakeConfig;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;
use sqlload_auth::snowflake_session::main::driver_session::driver_session;

/// Clients for `account`; nothing is sent until the first statement.
pub(in crate::adapters) fn connect_snowflake(
    account: SnowflakeAccount,
) -> Result<SnowflakeDestination, ApiError> {
    let destination = SnowflakeConfig {
        account: account.account,
        user: account.user,
        auth: account.auth,
        role: account.role,
        warehouse: account.warehouse,
        database: account.database.clone(),
        schema: SESSION_SCHEMA.to_owned(),
        base_url: account.base_url,
        session: account.session,
    };
    let http = build_http_client(&ConnectionCounter::default())?;
    let auth = Arc::new(Authenticator::from_config(&destination)?);
    Ok(SnowflakeDestination {
        link: SnowflakeLink::Api(Box::new(SnowflakeApi {
            sql: SqlClient::new(http.clone(), auth.clone(), &destination)
                .in_utc()
                .with_timeout(LOADER_STATEMENT_TIMEOUT_SECS),
            driver: Arc::new(driver_session(http.clone(), auth.clone(), &destination)),
            http,
            auth,
            config: destination,
        })),
        database: account.database,
        ddl: Arc::default(),
        stage: account.stage,
        file_stage: account.file_stage,
        stage_checks: Arc::default(),
    })
}
