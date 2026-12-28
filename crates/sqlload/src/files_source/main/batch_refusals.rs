//! Which columns of one batch's Parquet files a direct `COPY` would not load exactly.

use crate::files_source::_helpers::plan::columns::{joined_read, parquet_columns, record_refusal};
use crate::files_source::models::{BatchFooters, DataFile, FileColumn};

/// Each column of `files`' `footers` a direct `COPY` would not load exactly, and why, from its Arrow type and what the file stores (as Snowflake's own read refuses it, `snowflake`, or as any warehouse's does), including a column a file stores as a bare integer where plan's `known` columns are read another way, or the other way round.
pub fn batch_refusals(
    footers: &BatchFooters,
    files: &[DataFile],
    known: &[FileColumn],
    snowflake: bool,
) -> Vec<(String, String)> {
    let mut refused: Vec<(String, String)> = Vec::new();
    for data in files {
        let Some(footer) = footers.parquet.get(&data.file.store_key()) else {
            continue;
        };
        for column in parquet_columns(footer) {
            let planned = known
                .iter()
                .find(|known| known.name == column.name)
                .map(|known| known.stored_read);
            let refusal = match snowflake {
                true => column.snowflake_refusal,
                false => column.direct_refusal,
            };
            let reason = refusal.or_else(|| {
                planned
                    .filter(|planned| joined_read(*planned, column.stored_read).is_none())
                    .map(|_| {
                        format!(
                            "{} stored differently in {} than in the files plan sampled",
                            column.name, data.file.relative_key
                        )
                    })
            });
            if let Some(reason) = reason
                && !refused.iter().any(|(name, _)| *name == column.name)
            {
                refused.push((column.name, reason));
            }
        }
    }
    refused
}

/// Why Snowflake would not write the rows of the first of `files`' `footers` that it writes otherwise as SQLLoad's reader does, each loading whole into column `record` (`shape = "record"`; see [`record_refusal`]), as a refusal of `record`.
pub fn record_refusals(
    footers: &BatchFooters,
    files: &[DataFile],
    record: &str,
) -> Vec<(String, String)> {
    files
        .iter()
        .filter_map(|data| footers.parquet.get(&data.file.store_key()))
        .find_map(record_refusal)
        .map(|reason| (record.to_owned(), reason))
        .into_iter()
        .collect()
}
