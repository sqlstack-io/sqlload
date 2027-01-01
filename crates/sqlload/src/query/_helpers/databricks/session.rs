//! A Databricks connection a query runs on: a client for its SQL warehouse, proved by reading the session's time zone, which its TIMESTAMP columns read in.

use std::sync::Arc;

use serde_json::Value;

use crate::databricks_api::main::execute_statement::execute_statement;
use crate::databricks_api::models::DatabricksClient;
use crate::project::main::databricks_sign_in::databricks_sign_in;
use crate::project::main::databricks_warehouse_id::databricks_warehouse_id;
use crate::project::models::ConnectionConfig;
use crate::query::constants::DATABRICKS_CURRENT_TIMEZONE;
use crate::query::errors::QueryError;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;

/// An open Databricks connection for queries.
#[derive(Debug)]
pub(crate) struct DatabricksQuery {
    pub(crate) client: DatabricksClient,
    /// The Unity Catalog catalog the catalog calls list.
    pub(crate) catalog: String,
    /// The session's time zone, as Arrow names it.
    pub(crate) zone: String,
    /// Held by the query running on the connection, for as long as its stream runs.
    pub(crate) busy: Arc<tokio::sync::Mutex<()>>,
}

/// Opens `connection` for queries; a sign-in or time-zone read that fails is a [`QueryError::Connect`].
pub(crate) async fn open(connection: &ConnectionConfig) -> Result<DatabricksQuery, QueryError> {
    let ConnectionConfig::Databricks {
        server_hostname,
        http_path,
        catalog,
        ..
    } = connection
    else {
        return Err(QueryError::Connect(format!(
            "a {} connection is not a Databricks one",
            connection.kind()
        )));
    };
    let warehouse_id = databricks_warehouse_id(http_path).map_err(QueryError::Connect)?;
    let sign_in = databricks_sign_in(connection).map_err(QueryError::Connect)?;
    let http = build_http_client(&ConnectionCounter::default())
        .map_err(|error| QueryError::Connect(error.to_string()))?;
    let client = DatabricksClient::with_sign_in(http, server_hostname, warehouse_id, sign_in);
    let answer = execute_statement(&client, DATABRICKS_CURRENT_TIMEZONE)
        .await
        .map_err(|error| QueryError::Connect(error.to_string()))?;
    let zone = answer
        .rows
        .first()
        .and_then(|row| row.first().cloned().flatten())
        .unwrap_or_default();
    let zone = match zone.parse::<arrow_array::timezone::Tz>() {
        Ok(_) => zone,
        Err(error) => {
            tracing::debug!(%error, "the Databricks session's time zone is not one Arrow reads; query timestamps read in UTC");
            "UTC".to_owned()
        }
    };
    Ok(DatabricksQuery {
        client,
        catalog: catalog.clone(),
        zone,
        busy: Arc::default(),
    })
}

/// A Databricks API error as a query's.
pub(crate) fn api_error(error: ApiError) -> QueryError {
    match error {
        ApiError::Status { code, message, .. } => QueryError::Sql {
            message,
            code: Some(code),
        },
        other => QueryError::Sql {
            message: other.to_string(),
            code: None,
        },
    }
}

/// A statement response's failure as a query's error, its SQLSTATE as the code (else Databricks' error class); `None` when it did not fail.
pub(crate) fn statement_error(response: &Value) -> Option<QueryError> {
    let status = &response["status"];
    let state = status["state"].as_str().unwrap_or_default();
    if !matches!(state, "FAILED" | "CANCELED" | "CLOSED") {
        return None;
    }
    let error = &status["error"];
    let code = status["sql_state"]
        .as_str()
        .or_else(|| error["sql_state"].as_str())
        .or_else(|| error["error_code"].as_str())
        .map(str::to_owned);
    Some(QueryError::Sql {
        message: error["message"].as_str().map_or_else(
            || format!("Databricks ended the statement {state}"),
            str::to_owned,
        ),
        code,
    })
}
