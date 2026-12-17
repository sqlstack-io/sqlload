//! Whether DuckDB can read back the strings a merge's in-place updates touch.

use crate::memory_budget::constants::{DUCKDB_FOOTPRINT, DUCKDB_VECTOR_ROWS};
use crate::memory_budget::main::needed_budget::needed_budget;
use crate::memory_budget::models::DuckDbShare;
use crate::number_text::main::memory_text::memory_text;
use crate::number_text::main::thousands::thousands;

/// Why table `table` can't commit a merge updating rows in place, from `text` (`matched,rows,bytes`, as [`render_read_back_rows`](crate::adapters::contract::types::SqlAdapter::render_read_back_rows) gives them): DuckDB reads back the strings of the `matched` rows sharing a vector with them, at the table's average width (`bytes` of strings over `rows`), into memory that grows by doubling, outside its `memory_limit`. Past what `share` lets DuckDB hold, smaller pieces can't help, as each reads back the same vectors, so the problem names the `memory_limit` that fits. `Ok` when it fits, and on MotherDuck, whose servers update the rows (its share sets no row group limit).
pub fn read_back_problem(table: &str, text: &str, share: &DuckDbShare) -> Result<(), String> {
    let numbers = (text
        .split(',')
        .map(str::parse::<u64>)
        .collect::<Result<Vec<u64>, _>>())
    .map_err(|error| format!("the rows a merge updates: {error}"))?;
    let (&[matched, rows, bytes], false) = (&numbers[..], share.row_group_bytes == u64::MAX) else {
        return Ok(());
    };
    let read = u64::try_from(u128::from(matched) * u128::from(bytes) / u128::from(rows.max(1)))
        .unwrap_or(u64::MAX);
    let held = read.checked_next_power_of_two().unwrap_or(u64::MAX);
    match held > share.bytes {
        false => Ok(()),
        true => Err(format!(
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
