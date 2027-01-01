//! Clients for a BigQuery destination.

use std::sync::Arc;

use crate::adapters::bigquery::models::{BigQueryDestination, BigQueryLink};
use crate::bigquery_api::main::client::signed_in_client::signed_in_client;
use crate::project::main::bigquery_key::bigquery_key;
use crate::project::models::ConnectionConfig;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;

/// Clients for a `bigquery` connection, loading into `project` when the target overrides the connection's (which defaults to the credentials' own); jobs run in the connection's project. Nothing is sent until the first statement.
pub(in crate::adapters) fn connect_bigquery(
    connection: &ConnectionConfig,
    project: Option<&str>,
) -> Result<BigQueryDestination, ApiError> {
    let ConnectionConfig::BigQuery {
        project: own_project,
        location,
        service_account_key,
        credentials_path,
        impersonate_service_account,
        base_url,
        storage_url,
    } = connection
    else {
        return Err(ApiError::Protocol(format!(
            "a {} connection is not a BigQuery one",
            connection.kind()
        )));
    };
    let key = bigquery_key(service_account_key.as_ref(), credentials_path.as_deref())
        .map_err(ApiError::Protocol)?;
    let api = signed_in_client(
        build_http_client(&ConnectionCounter::default())?,
        (own_project.as_deref(), location.as_deref()),
        (key.as_ref(), impersonate_service_account.as_deref()),
        (base_url.as_deref(), storage_url.as_deref()),
    )?;
    Ok(BigQueryDestination {
        project: project.map_or_else(|| api.project.clone(), str::to_owned),
        link: BigQueryLink::Api(Box::new(api)),
        ddl: Arc::default(),
    })
}
