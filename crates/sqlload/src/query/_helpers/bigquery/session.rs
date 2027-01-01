//! A BigQuery connection a query runs on: a client signed in as the connection's settings say, proved by one token before the first query.

use std::sync::Arc;

use crate::bigquery_api::constants::SCOPE;
use crate::bigquery_api::main::client::signed_in_client::signed_in_client;
use crate::bigquery_api::models::BigQueryClient;
use crate::project::main::bigquery_key::bigquery_key;
use crate::project::models::ConnectionConfig;
use crate::query::errors::QueryError;
use sqlload_auth::google_identity::main::google_access_token::google_access_token;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::http_client::build_http_client;
use sqlload_auth::http::models::ConnectionCounter;

/// An open BigQuery connection for queries.
#[derive(Debug)]
pub(crate) struct BigQueryQuery {
    pub(crate) client: BigQueryClient,
    /// Held by the query running on the connection, for as long as its stream runs.
    pub(crate) busy: Arc<tokio::sync::Mutex<()>>,
}

/// Opens `connection` for queries; a sign-in that fails is a [`QueryError::Connect`].
pub(crate) async fn open(connection: &ConnectionConfig) -> Result<BigQueryQuery, QueryError> {
    let ConnectionConfig::BigQuery {
        project,
        location,
        service_account_key,
        credentials_path,
        impersonate_service_account,
        base_url,
        storage_url,
    } = connection
    else {
        return Err(QueryError::Connect(format!(
            "a {} connection is not a BigQuery one",
            connection.kind()
        )));
    };
    let connect = |error: ApiError| QueryError::Connect(error.to_string());
    let key = bigquery_key(service_account_key.as_ref(), credentials_path.as_deref())
        .map_err(QueryError::Connect)?;
    let client = signed_in_client(
        build_http_client(&ConnectionCounter::default()).map_err(connect)?,
        (project.as_deref(), location.as_deref()),
        (key.as_ref(), impersonate_service_account.as_deref()),
        (base_url.as_deref(), storage_url.as_deref()),
    )
    .map_err(connect)?;
    google_access_token(
        &client.http,
        &client.credentials,
        &client.token,
        (SCOPE, None),
    )
    .await
    .map_err(connect)?;
    Ok(BigQueryQuery {
        client,
        busy: Arc::default(),
    })
}

/// A BigQuery API error as a query's: BigQuery's refusal keeps its reason as the code.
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
