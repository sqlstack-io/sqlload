//! Build the shared clients every command uses.

use std::sync::Arc;

use crate::bigquery_api::main::client::signed_in_client::signed_in_client;
use crate::config::models::{Config, Destination, StagingKind};
use crate::databricks_api::models::DatabricksClient;
use crate::delivery::models::{DatabricksClients, SnowflakeClients, Warehouse, ZerobusSettings};
use crate::exporter::models::Clients;
use crate::sql_api::models::SqlClient;
use crate::streaming_api::models::StreamingClient;
use sqlload_auth::auth::main::account_url::account_url;
use sqlload_auth::auth::models::Authenticator;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::{ConnectionCounter, InFlight};
use sqlload_auth::snowflake_session::main::driver_session::driver_session;

/// Build every client on one counted HTTP pool.
pub fn build_clients(config: &Config) -> Result<Clients, ApiError> {
    let connections = ConnectionCounter::default();
    let http = build_http_client(&connections)?;
    let warehouse = match &config.destination {
        Destination::Snowflake(destination) => {
            let auth = Arc::new(Authenticator::from_config(destination)?);
            Warehouse::Snowflake(SnowflakeClients {
                sql: SqlClient::new(http.clone(), auth.clone(), destination),
                streaming: Arc::new(StreamingClient::new(
                    http.clone(),
                    auth.clone(),
                    destination,
                )),
                driver: Arc::new(driver_session(http.clone(), auth.clone(), destination)),
                account_url: account_url(destination),
                auth,
            })
        }
        Destination::Databricks(destination) => {
            let api = DatabricksClient::new(
                http.clone(),
                &destination.host,
                &destination.warehouse_id,
                (&destination.client_id, destination.client_secret.clone()),
            );
            let zerobus = match (config.staging.kind, &destination.zerobus_endpoint) {
                (StagingKind::None, Some(endpoint)) => Some(ZerobusSettings {
                    endpoint: endpoint.clone(),
                    workspace_url: api.host.clone(),
                    client_id: destination.client_id.clone(),
                    client_secret: destination.client_secret.clone(),
                }),
                _ => None,
            };
            Warehouse::Databricks(DatabricksClients { api, zerobus })
        }
        Destination::BigQuery(destination) => Warehouse::BigQuery(signed_in_client(
            http.clone(),
            (Some(&destination.project), Some(&destination.location)),
            (Some(&destination.service_account_key), None),
            (
                destination.base_url.as_deref(),
                destination.storage_url.as_deref(),
            ),
        )?),
    };
    Ok(Clients {
        http,
        connections,
        in_flight: InFlight::new(config.staging.max_in_flight),
        warehouse,
    })
}
