//! A Snowpipe Streaming client for a schema of this account.

use crate::adapters::contract::models::TableName;
use crate::adapters::contract::types::SqlAdapter;
use crate::adapters::snowflake::models::SnowflakeSql;
use crate::adapters::snowflake::models::{SnowflakeDestination, SnowflakeLink};
use crate::streaming_api::models::StreamingClient;
use sqlload_auth::http::errors::ApiError;

/// A streaming client for the schema of `table`.
pub(in crate::adapters) fn streaming_client(
    snowflake: &SnowflakeDestination,
    table: &TableName,
) -> Result<StreamingClient, ApiError> {
    let SnowflakeLink::Api(api) = &snowflake.link else {
        return Err(ApiError::Protocol(
            "Snowpipe Streaming needs SQLLoad's own credentials, which a caller's session does not give".to_owned(),
        ));
    };
    let stored = |name: &str| SnowflakeSql.stored_name(name);
    let mut config = api.config.clone();
    config.database = stored(table.database.as_deref().unwrap_or(&snowflake.database));
    config.schema = stored(&table.schema);
    Ok(StreamingClient::new(
        api.http.clone(),
        api.auth.clone(),
        &config,
    ))
}
