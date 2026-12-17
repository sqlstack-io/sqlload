use serde_json::{Value, json};

use crate::sql_api::_helpers::results::{parse_columns, parse_rows};
use crate::sql_api::constants::SQL_API_REQUEST_TIMEOUT;
use crate::sql_api::models::{SqlClient, SqlRows};
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::http::main::check_response::check_response;
use sqlload_auth::snowflake_session::main::session_parameters::session_parameters;

/// The request body for one statement.
pub(crate) fn statement_body(client: &SqlClient, statement: &str) -> Value {
    let mut body = json!({
        "statement": statement,
        "timeout": client.timeout_secs,
        "database": client.destination.database,
        "schema": client.destination.schema,
    });
    if let Some(warehouse) = &client.destination.warehouse {
        body["warehouse"] = json!(warehouse);
    }
    if let Some(role) = &client.destination.role {
        body["role"] = json!(role);
    }
    let own = match client.utc_sessions {
        true => json!({ "TIMEZONE": "UTC" }),
        false => Value::Null,
    };
    let parameters = session_parameters(&client.destination.session, own);
    if parameters
        .as_object()
        .is_some_and(|parameters| !parameters.is_empty())
    {
        body["parameters"] = parameters;
    }
    body
}

/// The request body for several statements run in order in one session, so a transaction can span them.
pub(crate) fn script_body(client: &SqlClient, statements: &[String]) -> Value {
    let mut body = statement_body(client, &statements.join(";\n"));
    body["parameters"]["MULTI_STATEMENT_COUNT"] = json!(statements.len().to_string());
    body
}

/// An authenticated request to the account host.
pub(crate) async fn request(
    client: &SqlClient,
    method: reqwest::Method,
    path: &str,
) -> Result<reqwest::RequestBuilder, ApiError> {
    let bearer = client.auth.bearer().await?;
    Ok(client
        .http
        .request(method, format!("{}{path}", client.base_url))
        .timeout(
            client
                .destination
                .session
                .network_timeout
                .unwrap_or(SQL_API_REQUEST_TIMEOUT),
        )
        .bearer_auth(bearer.token)
        .header("X-Snowflake-Authorization-Token-Type", bearer.token_type)
        .header("Accept", "application/json"))
}

/// The first page's rows plus every further result partition.
pub(crate) async fn collect_partitions(
    client: &SqlClient,
    first: &Value,
    handle: &str,
) -> Result<SqlRows, ApiError> {
    let columns = parse_columns(first);
    let mut rows = parse_rows(first);
    let partitions = first["resultSetMetaData"]["partitionInfo"]
        .as_array()
        .map_or(1, Vec::len);
    for partition in 1..partitions {
        let path = format!("/api/v2/statements/{handle}?partition={partition}");
        let response = check_response(
            request(client, reqwest::Method::GET, &path)
                .await?
                .send()
                .await?,
        )
        .await?;
        let page: Value = response.json().await?;
        rows.extend(parse_rows(&page));
    }
    Ok(SqlRows { columns, rows })
}
