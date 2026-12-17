//! The files in an internal stage folder, asked of the session without downloading them.

use crate::stage_api::_helpers::stage_response::parse_stage_downloads;
use crate::stage_api::models::StageDownloads;
use sqlload_auth::http::errors::ApiError;
use sqlload_auth::snowflake_session::models::DriverSession;

/// The files under internal stage folder `stage_path` (such as `@~/folder/`), with their S3 location, temporary credentials and keys, from a `GET` that downloads nothing.
pub async fn stage_downloads(
    session: &DriverSession,
    stage_path: &str,
) -> Result<StageDownloads, ApiError> {
    let data = session
        .query(&format!("GET {stage_path} 'file:///sqlload/download/'"))
        .await?;
    parse_stage_downloads(&data).map_err(ApiError::Protocol)
}
