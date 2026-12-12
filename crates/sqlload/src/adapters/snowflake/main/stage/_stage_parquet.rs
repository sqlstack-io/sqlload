//! Upload a Parquet file to an internal stage.

use crate::adapters::snowflake::_helpers::session::link::{put_staged, stage_credentials};
use crate::adapters::snowflake::models::{SnowflakeDestination, StagedFile};
use crate::stage_api::models::{PutOutcome, StageInfo};
use sqlload_auth::http::errors::ApiError;

/// Write the file with `known` credentials, fetching new ones when there are none or they expired; returns the credentials that worked, so a batch's files need one fetch.
pub(in crate::adapters) async fn stage_parquet(
    destination: &SnowflakeDestination,
    mut known: Option<StageInfo>,
    file: StagedFile<'_>,
) -> Result<StageInfo, ApiError> {
    for _ in 0..2 {
        let stage = match known.take() {
            Some(stage) => stage,
            None => stage_credentials(destination, file.stage).await?,
        };
        let outcome = put_staged(destination, &stage, file.key, file.body).await?;
        if outcome == PutOutcome::Uploaded {
            return Ok(stage);
        }
    }
    Err(ApiError::Protocol(
        "stage credentials expired twice in a row".to_owned(),
    ))
}
