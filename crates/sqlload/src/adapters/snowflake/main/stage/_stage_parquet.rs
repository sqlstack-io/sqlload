//! Upload a Parquet file to an internal stage.

use crate::adapters::snowflake::_helpers::session::link::{
    caller_put, put_staged, stage_credentials,
};
use crate::adapters::snowflake::models::{SnowflakeDestination, SnowflakeLink, StagedFile};
use crate::stage_api::models::{PutOutcome, StageInfo};
use sqlload_auth::http::errors::ApiError;

/// Write the file with `known` credentials, fetching new ones when there are none or they expired; returns the credentials that worked, so a batch's files need one fetch. A caller's session `PUT`s the file from this machine itself, and returns none.
pub(in crate::adapters) async fn stage_parquet(
    destination: &SnowflakeDestination,
    mut known: Option<StageInfo>,
    file: StagedFile<'_>,
) -> Result<Option<StageInfo>, ApiError> {
    if let SnowflakeLink::Caller(session) = &destination.link {
        return caller_put(session, file).await.map(|()| None);
    }
    for _ in 0..2 {
        let stage = match known.take() {
            Some(stage) => stage,
            None => stage_credentials(destination, file.stage).await?,
        };
        let outcome = put_staged(destination, &stage, file.key, file.body).await?;
        if outcome == PutOutcome::Uploaded {
            return Ok(Some(stage));
        }
    }
    Err(ApiError::Protocol(
        "stage credentials expired twice in a row".to_owned(),
    ))
}
