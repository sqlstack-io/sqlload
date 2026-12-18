//! Whether DuckDB can copy the rows a merge rebuilding a table beside itself leaves, a vector at a time.

use crate::memory_budget::constants::{DUCKDB_FOOTPRINT, DUCKDB_VECTOR_ROWS};
use crate::memory_budget::main::needed_budget::needed_budget;
use crate::memory_budget::models::{DuckDbShare, KeptVector};
use crate::number_text::main::memory_text::memory_text;
use crate::number_text::main::thousands::thousands;

/// The vectors of table `table` holding rows a merge rebuilding it beside itself leaves, from `text` (`rows,bytes` of the table, then `vector:rows:kept` for each, as [`render_kept_vectors`](crate::adapters::contract::types::SqlAdapter::render_kept_vectors) gives them). Copying even some rows of a vector reads the strings of all its rows, at the table's average width, into memory that grows by doubling, outside DuckDB's `memory_limit`: past what `share` lets DuckDB hold, neither updating the rows in place nor copying the rest fits, and the problem names the `memory_limit` that does.
pub fn copied_vectors(
    table: &str,
    text: &str,
    share: &DuckDbShare,
) -> Result<Vec<KeptVector>, String> {
    let number = |value: &str| {
        (value.parse::<u64>()).map_err(|error| format!("the rows a merge leaves: {error}"))
    };
    let mut parts = text.split(',');
    let rows = number(parts.next().unwrap_or_default())?.max(1);
    let bytes = number(parts.next().unwrap_or_default())?;
    let mut vectors: Vec<KeptVector> = Vec::new();
    for part in parts {
        let mut numbers = part.split(':').map(number);
        let mut next = || numbers.next().unwrap_or(Ok(0));
        let (vector, held, kept) = (next()?, next()?, next()?);
        let read = u64::try_from(u128::from(held) * u128::from(bytes) / u128::from(rows))
            .unwrap_or(u64::MAX);
        let fits = read.checked_next_power_of_two().unwrap_or(u64::MAX);
        if fits > share.bytes {
            return Err(format!(
                "{table}: the merge updates more strings than DuckDB reads back in place, and rebuilding the table beside itself copies the {} rows it leaves of a group of {} ({} rows each), reading back the group's {} of strings, about {} as DuckDB holds them, outside its {} memory_limit and past the {} DuckDB may hold; {}",
                thousands(kept),
                thousands(held),
                thousands(DUCKDB_VECTOR_ROWS),
                memory_text(read),
                memory_text(fits),
                memory_text(share.memory_limit),
                memory_text(share.bytes),
                needed_budget(fits / DUCKDB_FOOTPRINT)
            ));
        }
        vectors.push(KeptVector {
            vector,
            whole: kept == held,
            bytes: read,
            kept: (
                kept,
                u64::try_from(u128::from(kept) * u128::from(bytes) / u128::from(rows))
                    .unwrap_or(u64::MAX),
            ),
        });
    }
    Ok(vectors)
}
