//! A reader for a `databricks` source.

use crate::databricks_api::models::DatabricksClient;
use crate::databricks_source::errors::DatabricksSourceError;
use crate::databricks_source::models::DatabricksReader;
use crate::project::main::databricks_sign_in::databricks_sign_in;
use crate::project::main::databricks_warehouse_id::databricks_warehouse_id;
use crate::project::models::{ConnectionConfig, ProjectConfig, SourceConfig};
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;

/// A reader for `source`'s `databricks` connection, reading the tables of its catalog through its SQL warehouse; nothing is sent yet.
pub fn databricks_reader(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<DatabricksReader, DatabricksSourceError> {
    let Some(
        connection @ ConnectionConfig::Databricks {
            server_hostname,
            http_path,
            catalog,
            ..
        },
    ) = project.connections.get(&source.connection)
    else {
        return Err(DatabricksSourceError::Invalid(format!(
            "connection {:?} is not a databricks connection",
            source.connection
        )));
    };
    let warehouse_id =
        databricks_warehouse_id(http_path).map_err(DatabricksSourceError::Invalid)?;
    let http = build_http_client(&ConnectionCounter::default())?;
    Ok(DatabricksReader {
        client: DatabricksClient::with_sign_in(
            http,
            server_hostname,
            warehouse_id,
            databricks_sign_in(connection).map_err(|problem| {
                DatabricksSourceError::Invalid(format!(
                    "connection {:?} {problem}",
                    source.connection
                ))
            })?,
        ),
        catalog: catalog.clone(),
    })
}
