//! Clients for a Databricks destination.

use std::sync::Arc;

use crate::adapters::databricks::_helpers::stage::folders::volume_path;
use crate::adapters::databricks::models::{DatabricksDestination, DatabricksLink};
use crate::databricks_api::models::DatabricksClient;
use crate::project::main::databricks_sign_in::databricks_sign_in;
use crate::project::main::databricks_warehouse_id::databricks_warehouse_id;
use crate::project::models::ConnectionConfig;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;

/// Clients for a `databricks` connection, loading into `catalog` when the target overrides the connection's; nothing is sent until the first statement.
pub(in crate::adapters) fn connect_databricks(
    connection: &ConnectionConfig,
    catalog: Option<&str>,
) -> Result<DatabricksDestination, ApiError> {
    let ConnectionConfig::Databricks {
        server_hostname,
        http_path,
        catalog: own_catalog,
        volume,
        ..
    } = connection
    else {
        return Err(ApiError::Protocol(format!(
            "a {} connection is not a Databricks one",
            connection.kind()
        )));
    };
    let volume = volume.as_deref().ok_or_else(|| {
        ApiError::Protocol(
            "a databricks connection a target loads into needs volume = \"CATALOG.SCHEMA.VOLUME\""
                .to_owned(),
        )
    })?;
    let warehouse_id = databricks_warehouse_id(http_path).map_err(ApiError::Protocol)?;
    let http = build_http_client(&ConnectionCounter::default())?;
    Ok(DatabricksDestination {
        link: DatabricksLink::Api(Box::new(DatabricksClient::with_sign_in(
            http,
            server_hostname,
            warehouse_id,
            databricks_sign_in(connection).map_err(ApiError::Auth)?,
        ))),
        catalog: catalog.unwrap_or(own_catalog).to_owned(),
        volume: volume_path(volume),
        ddl: Arc::default(),
        external_locations: Arc::default(),
    })
}
