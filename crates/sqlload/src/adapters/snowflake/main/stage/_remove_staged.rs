//! Delete staged files from an internal stage.

use crate::adapters::snowflake::models::SnowflakeDestination;
use crate::sql_api::main::execute_sql::execute_sql;
use sqlload_auth::http::errors::ApiError;

/// Remove every file under `folder` (ending in `/`) of `stage` (as SQL, such as `@~`).
pub(in crate::adapters) async fn remove_staged(
    destination: &SnowflakeDestination,
    stage: &str,
    folder: &str,
) -> Result<(), ApiError> {
    let statement = format!("REMOVE {stage}/{folder}");
    execute_sql(&destination.sql, &statement).await.map(|_| ())
}
