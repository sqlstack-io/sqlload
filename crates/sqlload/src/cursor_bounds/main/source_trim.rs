//! Where a `session` table's cursor `delete_insert` reads from when its query ends before the table does.

use std::cmp::Ordering;

use crate::adapters::contract::main::cursor_text::cursor_text;
use crate::column_types::models::ColumnType;
use crate::loader::models::{SourceNewest, TableSpec};
use crate::run_log::main::cursor_order::cursor_order;

/// Where a `session` table's cursor `delete_insert` reads from when its query's newest cursor value (`source_newest`) is older than `newest`, the table's (a value that could not be read fails the table): from that value, or `from` when lower, with a note, so the delete drops the table's newer rows and replaces the query's newest stretch; without `allow_empty` it fails instead, naming both values. `None` when the query reaches the table's newest value, or was not read.
pub fn source_trim(
    spec: &TableSpec,
    cursor_type: &ColumnType,
    (from, newest): (&str, &str),
) -> Result<Option<(String, String)>, String> {
    let (value, cursor) = match (&spec.source_newest, &spec.cursor) {
        (Some(SourceNewest::Value(value)), Some(cursor)) => (value, cursor),
        (Some(SourceNewest::Failed(problem)), Some(cursor)) => {
            return Err(format!(
                "the source's newest {} could not be read, so SQLLoad can't tell whether the source ends before the table; nothing was written: {problem}",
                cursor.label()
            ));
        }
        _ => return Ok(None),
    };
    let source = cursor_text(value, cursor_type, spec.zone())
        .map_err(|problem| format!("the source's newest {}: {problem}", cursor.label()))?;
    if cursor_order(&source, newest, cursor_type) != Ordering::Less {
        return Ok(None);
    }
    if !spec.allow_empty {
        return Err(format!(
            "the source ends at {} {source}, but the table holds rows up to {newest}; nothing was written. Set allow_empty = true to drop the table's newer rows, or fix the source",
            cursor.label()
        ));
    }
    let start = match cursor_order(&source, from, cursor_type) {
        Ordering::Less => source.clone(),
        _ => from.to_owned(),
    };
    Ok(Some((
        start.clone(),
        format!(
            "{} from {start} (the source's newest {source}; allow_empty drops the table's rows after it, up to {newest})",
            cursor.label()
        ),
    )))
}
