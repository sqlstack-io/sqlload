//! Delete staged files from an internal stage.

use crate::adapters::snowflake::_helpers::session::link::sql_rows;
use crate::adapters::snowflake::models::SnowflakeDestination;
use sqlload_auth::http::errors::ApiError;

/// Remove every file under `folder` (ending in `/`) of `stage` (as SQL, such as `@~`).
pub(in crate::adapters) async fn remove_staged(
    destination: &SnowflakeDestination,
    stage: &str,
    folder: &str,
) -> Result<(), ApiError> {
    let statement = format!("REMOVE {stage}/{folder}");
    sql_rows(destination, &statement).await.map(|_| ())
}
