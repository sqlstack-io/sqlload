//! Have the caller's session load a Parquet file.

use std::path::PathBuf;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::_helpers::blocking::on_session;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;

/// Load the zstd Parquet file at `file` into `table` on the destination's session.
pub(in crate::adapters) async fn load_parquet(
    destination: &SessionDestination,
    table: TableName,
    file: PathBuf,
) -> Result<(), LoaderError> {
    on_session(destination, move |session| {
        session.load_parquet(&table, &file)
    })
    .await
}
