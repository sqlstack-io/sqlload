//! How a DuckDB merge updates the rows its staged keys match, within what DuckDB may hold.

use crate::memory_budget::constants::{DUCKDB_FOOTPRINT, DUCKDB_VECTOR_ROWS};
use crate::memory_budget::main::needed_budget::needed_budget;
use crate::memory_budget::models::{DuckDbShare, MergeRoute};
use crate::number_text::main::memory_text::memory_text;
use crate::number_text::main::thousands::thousands;

/// How table `table` commits a merge updating rows, from `text` (`matched,rows,bytes,referenced`, as [`render_read_back_rows`](crate::adapters::contract::types::SqlAdapter::render_read_back_rows) gives them): DuckDB updates in place by reading back the strings of the `matched` rows sharing a vector with them, at the table's average width (`bytes` of strings over `rows`), into memory that grows by doubling, outside its `memory_limit`. Within what `share` lets DuckDB hold, in place; past it, smaller pieces can't help, as each reads back the same vectors, so the table is rebuilt beside itself where `rebuilds` allows it and no foreign key (`referenced`) points at it; otherwise the problem names the `memory_limit` that fits. In place on MotherDuck, whose servers update the rows (its share sets no row group limit).
pub fn merge_route(
    table: &str,
    text: &str,
    (share, rebuilds): (&DuckDbShare, bool),
) -> Result<MergeRoute, String> {
    let numbers = (text
        .split(',')
        .map(str::parse::<u64>)
        .collect::<Result<Vec<u64>, _>>())
    .map_err(|error| format!("the rows a merge updates: {error}"))?;
    let (&[matched, rows, bytes, referenced], false) =
        (&numbers[..], share.row_group_bytes == u64::MAX)
    else {
        return Ok(MergeRoute::InPlace);
    };
    let read = u64::try_from(u128::from(matched) * u128::from(bytes) / u128::from(rows.max(1)))
        .unwrap_or(u64::MAX);
    let held = read.checked_next_power_of_two().unwrap_or(u64::MAX);
    match (held > share.bytes, rebuilds && referenced == 0) {
        (false, _) => Ok(MergeRoute::InPlace),
        (true, true) => Ok(MergeRoute::Rebuild { held }),
        (true, false) => Err(format!(
            "{table}: the merge updates rows in place, and DuckDB reads back the {} of strings in the {} rows sharing their vectors ({} rows each), about {} as it holds them, outside its {} memory_limit and past the {} DuckDB may hold; {}",
            memory_text(read),
            thousands(matched),
            thousands(DUCKDB_VECTOR_ROWS),
            memory_text(held),
            memory_text(share.memory_limit),
            memory_text(share.bytes),
            needed_budget(held / DUCKDB_FOOTPRINT)
        )),
    }
}
