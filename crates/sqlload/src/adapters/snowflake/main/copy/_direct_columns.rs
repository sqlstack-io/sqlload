//! What a direct `COPY` of a files batch fills each column with.

use crate::adapters::contract::models::DirectBatch;
use crate::adapters::snowflake::_helpers::write::direct_load::{filled_columns, staged_as_text};
use crate::adapters::snowflake::models::CopyColumn;

/// The columns a direct `COPY` of `batch` fills: its write columns when it writes the target or a build table, the staged columns (JSON and UUIDs as text) when it writes the staging table.
pub(in crate::adapters) fn direct_columns(batch: &DirectBatch<'_>) -> Vec<CopyColumn> {
    let staged = staged_as_text(batch.target.columns);
    let carried = match batch.target.direct || batch.target.builds {
        true => batch.write_columns,
        false => staged.as_slice(),
    };
    filled_columns(
        batch.spec,
        (batch.read, batch.live),
        carried,
        (batch.target.load_id, batch.loaded_at),
    )
}
