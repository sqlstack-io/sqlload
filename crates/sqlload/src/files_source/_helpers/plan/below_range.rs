use std::collections::{HashMap, HashSet};

use crate::column_types::models::ColumnType;
use crate::files_source::_helpers::plan::window::in_window;
use crate::files_source::constants::SOURCE_VERSION_COLUMN;
use crate::files_source::models::FileSelection;

/// A listed file outside the load's range: its name, version and partition cursor value.
pub(crate) struct OutsideFile<'a> {
    pub(crate) name: &'a str,
    pub(crate) version: &'a str,
    pub(crate) value: &'a str,
}

/// Why `file`, outside `request`'s range, fails the table rather than being skipped, which would keep its partition's old rows or never load it: it lies below `from` and the table holds it (`held`, by name) at another version or at one it can't tell, or doesn't hold it but holds other files of its partition (`held_values`), or holds any files while it lies at or after `cursor_start`; `None` when skipping it is right.
pub(crate) fn below_range_refusal(
    request: &FileSelection<'_>,
    (held, held_values): (&HashMap<&str, Vec<&str>>, &HashSet<String>),
    file: &OutsideFile<'_>,
) -> Result<Option<String>, String> {
    let (Some((column, column_type)), Some(from)) = (request.cursor, request.from) else {
        return Ok(None);
    };
    let OutsideFile {
        name,
        version,
        value,
    } = *file;
    if in_window(value, column_type, Some(from), None)? {
        return Ok(None);
    }
    let fixes = format!(
        "Fix: set replace_key to replace rows by a column the files hold (and drop cursor_column), load from it with --start-cursor {value}, or rebuild the table with --reload"
    );
    let was = held
        .get(name)
        .filter(|versions| !versions.contains(&version))
        .and_then(|versions| versions.last());
    let new = !held.contains_key(name);
    Ok(match was {
        Some(&"") => Some(format!(
            "{name} was loaded without its version ({SOURCE_VERSION_COLUMN} is empty, as in rows loaded before SQLLoad recorded it), and its {column} {value} is below this load's range, which starts at {from}, so whether it changed since can't be told and delete_insert would skip it. Fix: rebuild the table with --reload, which records each file's version"
        )),
        Some(was) => Some(format!(
            "{name} changed since it was loaded (version {was} is now {version}), but its {column} {value} is below this load's range, which starts at {from}, so delete_insert would skip it and keep its old rows. {fixes}"
        )),
        None if new && held_values.contains(value) => Some(format!(
            "{name} is new, but its {column} {value} is below this load's range, which starts at {from}, and the table holds other files of {column} {value}, so delete_insert would skip it and never load its rows. {fixes}"
        )),
        None if new
            && !held.is_empty()
            && !before_cursor_start(value, column_type, request.cursor_start)? =>
        {
            Some(format!(
                "{name} is new, but its {column} {value} is below this load's range, which starts at {from}, so delete_insert would skip it and never load its rows. {fixes}"
            ))
        }
        None => None,
    })
}

/// Whether `value` lies before `cursor_start`, which leaves its files out on purpose.
fn before_cursor_start(
    value: &str,
    column_type: &ColumnType,
    cursor_start: Option<&str>,
) -> Result<bool, String> {
    match cursor_start {
        Some(start) => Ok(!in_window(value, column_type, Some(start), None)?),
        None => Ok(false),
    }
}
