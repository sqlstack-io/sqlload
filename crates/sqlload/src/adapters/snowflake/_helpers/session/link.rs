//! Run statements and scripts and reach stages over whichever link reaches Snowflake.

use crate::adapters::snowflake::models::SnowflakeDestination;
use crate::sql_api::main::execute_script::execute_script;
use crate::sql_api::main::execute_script_rows::execute_script_rows;
use crate::sql_api::main::execute_sql::execute_sql;
use crate::sql_api::models::SqlRows;
use crate::stage_api::main::put_stage_file::put_stage_file;
use crate::stage_api::models::{PutOutcome, StageInfo};
use sqlload_auth::http::errors::ApiError;

/// Run one statement and return its result, its columns named.
pub(crate) async fn sql_rows(
    destination: &SnowflakeDestination,
    statement: &str,
) -> Result<SqlRows, ApiError> {
    execute_sql(&destination.sql, statement).await
}

/// Run `statements` in order in one session, so `BEGIN` ... `COMMIT` among them is one transaction.
pub(crate) async fn run_script(
    destination: &SnowflakeDestination,
    statements: &[String],
) -> Result<(), ApiError> {
    execute_script(&destination.sql, statements).await
}

/// Run `statements` in order in one session and return each one's result.
pub(crate) async fn script_rows(
    destination: &SnowflakeDestination,
    statements: &[String],
) -> Result<Vec<SqlRows>, ApiError> {
    execute_script_rows(&destination.sql, statements).await
}

/// Run one statement on the driver's session, which holds the temporary tables stage probes use.
pub(crate) async fn driver_run(
    destination: &SnowflakeDestination,
    statement: &str,
) -> Result<(), ApiError> {
    destination.driver.run(statement).await
}

/// The upload credentials of `stage`, from a no-bytes `PUT`.
pub(crate) async fn stage_credentials(
    destination: &SnowflakeDestination,
    stage: &str,
) -> Result<StageInfo, ApiError> {
    destination.driver.stage_info(stage).await
}

/// Write `body` as `key` with the stage's credentials `stage`.
pub(crate) async fn put_staged(
    destination: &SnowflakeDestination,
    stage: &StageInfo,
    key: &str,
    body: &[u8],
) -> Result<PutOutcome, ApiError> {
    put_stage_file(&destination.http, stage, key, body).await
}
