//! A client for a ClickHouse destination.

use std::sync::Arc;
use std::time::Duration;

use crate::adapters::clickhouse::constants::{DEFAULT_HTTP_PORT, DEFAULT_HTTPS_PORT};
use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseHttp, ClickHouseLink};
use crate::project::main::clickhouse_settings::clickhouse_settings;
use crate::project::models::ConnectionConfig;
use sqlload_auth::http::constants::DEFAULT_CONNECT_TIMEOUT;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client_with_connect_timeout::build_http_client_with_connect_timeout;
use sqlload_auth::http::models::ConnectionCounter;

/// A client for a `clickhouse` connection, on HTTPS with `secure`, in its `database` with its `settings`; nothing is sent until the first statement.
pub(in crate::adapters) fn connect_clickhouse(
    connection: &ConnectionConfig,
) -> Result<ClickHouseDestination, ApiError> {
    let ConnectionConfig::ClickHouse {
        host,
        port,
        user,
        password,
        secure,
        database,
        connect_timeout,
        ..
    } = connection
    else {
        return Err(ApiError::Protocol(format!(
            "a {} connection is not a ClickHouse one",
            connection.kind()
        )));
    };
    let (scheme, default_port) = match secure {
        true => ("https", DEFAULT_HTTPS_PORT),
        false => ("http", DEFAULT_HTTP_PORT),
    };
    Ok(ClickHouseDestination {
        link: ClickHouseLink::Http(ClickHouseHttp {
            http: build_http_client_with_connect_timeout(
                &ConnectionCounter::default(),
                connect_timeout.map_or(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs),
            )?,
            url: format!("{scheme}://{host}:{}/", port.unwrap_or(default_port)),
            user: user.clone(),
            password: password.clone(),
            database: database.clone(),
            settings: clickhouse_settings(connection).map_err(ApiError::Protocol)?,
        }),
        ddl: Arc::default(),
    })
}
