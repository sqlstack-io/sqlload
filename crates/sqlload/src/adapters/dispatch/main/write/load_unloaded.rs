//! A warehouse source's unloaded files loaded by the destination itself.

use crate::adapters::contract::models::{DirectLoaded, UnloadedBatch};
use crate::adapters::dispatch::models::Writer;
use crate::load_cancel::constants::LOAD_CANCELLED;
use crate::load_cancel::main::load_cancelled::load_cancelled;
use crate::loader::errors::LoaderError;

/// Load `batch` by having the destination read the unloaded files itself; `None` when it does not read them (the plan then has SQLLoad read them). A cancelled load loads none.
pub async fn load_unloaded(
    writer: &mut Writer,
    batch: &UnloadedBatch<'_>,
) -> Result<Option<DirectLoaded>, LoaderError> {
    if load_cancelled() {
        return Err(LoaderError::Invalid(LOAD_CANCELLED.to_owned()));
    }
    match writer {
        Writer::DuckDb(duckdb) => duckdb.pull_unloaded(batch).await.map(Some),
        Writer::Snowflake(snowflake) => snowflake.pull_unloaded(batch).await.map(Some),
        Writer::ClickHouse(clickhouse) => clickhouse.pull_unloaded(batch).await.map(Some),
        Writer::Databricks(databricks) => databricks.pull_unloaded(batch).await.map(Some),
        Writer::BigQuery(bigquery) => bigquery.pull_unloaded(batch).await.map(Some),
        _ => Ok(None),
    }
}
