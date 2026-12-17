//! Where a `PUT` to an internal stage uploads, asked of the session without sending bytes.

use crate::stage_api::_helpers::stage_response::parse_stage_info;
use crate::stage_api::models::StageInfo;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::snowflake_session::models::DriverSession;

/// Upload location, temporary credentials and encryption material for `stage`, from a `PUT` that sends no bytes.
pub async fn stage_info(session: &DriverSession, stage: &str) -> Result<StageInfo, ApiError> {
    let statement = format!(
        "PUT 'file:///sqlload/placeholder.json.gz' @{stage} AUTO_COMPRESS=FALSE SOURCE_COMPRESSION=GZIP OVERWRITE=TRUE"
    );
    let data = session.query(&statement).await?;
    parse_stage_info(&data).map_err(ApiError::Protocol)
}
