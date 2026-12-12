//! List stage objects.

use crate::adapters::snowflake::_helpers::session::link::sql_rows;
use crate::adapters::snowflake::models::ShownStage;
use crate::adapters::snowflake::models::SnowflakeDestination;
use sqlload_auth::http::errors::ApiError;

/// The name, URL and storage integration of each stage `query` (a `SHOW STAGES`) lists.
pub(in crate::adapters) async fn show_stages(
    destination: &SnowflakeDestination,
    query: &str,
) -> Result<Vec<ShownStage>, ApiError> {
    let rows = sql_rows(destination, query).await?;
    let field = |row: &[Option<String>], name: &str| {
        rows.column(name)
            .and_then(|index| row.get(index).cloned().flatten())
            .unwrap_or_default()
    };
    Ok(rows
        .rows
        .iter()
        .map(|row| ShownStage {
            name: field(row, "name"),
            url: field(row, "url"),
            storage_integration: field(row, "storage_integration"),
        })
        .collect())
}
