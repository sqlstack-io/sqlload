use std::collections::{HashMap, HashSet};

use crate::column_types::models::ColumnType;
use crate::file_store::models::{OpenFolder, StoredFile};
use crate::files_source::_helpers::parquet::footers::parquet_footer;
use crate::files_source::_helpers::plan::partitions::data_file;
use crate::files_source::_helpers::plan::window::in_window;
use crate::files_source::constants::{LATE_FILES_SHOWN, LATE_FOOTERS_READ, SOURCE_VERSION_COLUMN};
use crate::files_source::models::{DataFile, FileSelection};

/// A listed file outside the load's range: its name, version and partition cursor value.
pub(crate) struct OutsideFile<'a> {
    pub(crate) name: &'a str,
    pub(crate) version: &'a str,
    pub(crate) value: &'a str,
}

/// What to do with `file`, outside `request`'s range: fail the table (`Err`, naming the fixes) when skipping it would keep its partition's old rows or never load it, as it lies below `from` and the table holds it (`held`, by name) at another version or at one it can't tell, or doesn't hold it but holds other files of its partition (`held_values`); `Ok(true)` for a late file to warn of, one it doesn't hold below `from`, while it holds others, at or after `cursor_start` (a day that arrived late, or one whose rows were deleted, as the table can't tell them apart); `Ok(false)` to skip it quietly.
pub(crate) fn below_range(
    request: &FileSelection<'_>,
    (held, held_values): (&HashMap<&str, Vec<&str>>, &HashSet<String>),
    file: &OutsideFile<'_>,
) -> Result<Result<bool, String>, String> {
    let (Some((column, column_type)), Some(from)) = (request.cursor, request.from) else {
        return Ok(Ok(false));
    };
    let OutsideFile {
        name,
        version,
        value,
    } = *file;
    if in_window(value, column_type, Some(from), None)? {
        return Ok(Ok(false));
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
        Some(&"") => Err(format!(
            "{name} was loaded without its version ({SOURCE_VERSION_COLUMN} is empty, as in rows loaded before SQLLoad recorded it), and its {column} {value} is below this load's range, which starts at {from}, so whether it changed since can't be told and delete_insert would skip it. Fix: rebuild the table with --reload, which records each file's version"
        )),
        Some(was) => Err(format!(
            "{name} changed since it was loaded (version {was} is now {version}), but its {column} {value} is below this load's range, which starts at {from}, so delete_insert would skip it and keep its old rows. {fixes}"
        )),
        None if new && held_values.contains(value) => Err(format!(
            "{name} is new, but its {column} {value} is below this load's range, which starts at {from}, and the table holds other files of {column} {value}, so delete_insert would skip it and never load its rows. {fixes}"
        )),
        None => Ok(new
            && !held.is_empty()
            && !before_cursor_start(value, column_type, request.cursor_start)?),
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

/// The warning for `late` files (see [`below_range`]), which this load leaves out: their names, and how to load them; `None` when there are none, or every one is a Parquet file whose footer, read from `folder`, says it holds no rows (an empty day, which the table can't hold a row of). Only the first [`LATE_FOOTERS_READ`] footers are read, so a folder of many old files costs a bounded number of reads each run; the rest, and a footer that can't be read, count as rows.
pub(crate) async fn late_warning(
    folder: Option<&OpenFolder>,
    late: &[DataFile],
    (location, (column, column_type), from): (&str, (&str, &ColumnType), &str),
) -> Option<String> {
    let mut named: Vec<(String, &str)> = Vec::new();
    for (index, data) in late.iter().enumerate() {
        let empty = match folder.filter(|_| index < LATE_FOOTERS_READ) {
            Some(folder) => parquet_footer(folder, &data.file)
                .await
                .is_ok_and(|footer| footer.metadata().file_metadata().num_rows() == 0),
            None => false,
        };
        let value = data
            .partitions
            .iter()
            .find(|(key, _)| key == column)
            .map(|(_, value)| value.as_str());
        if let (false, Some(value)) = (empty, value) {
            named.push((format!("{location}{}", data.file.relative_key), value));
        }
    }
    let earliest =
        named
            .iter()
            .map(|(_, value)| *value)
            .reduce(|earliest, value| {
                match in_window(value, column_type, None, Some(earliest)) {
                    Ok(true) => value,
                    _ => earliest,
                }
            })?;
    let shown: Vec<&str> = named
        .iter()
        .take(LATE_FILES_SHOWN)
        .map(|(name, _)| name.as_str())
        .collect();
    let more = match named.len().saturating_sub(LATE_FILES_SHOWN) {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    Some(format!(
        "new files below this load's range, which starts at {from}, were not loaded ({}): {}{more}. The table holds no rows of them, so they arrived late or their rows were deleted; to load them, run with --start-cursor {earliest} (delete_insert then replaces every {column} from it on), or rebuild the table with --reload; to leave them out, set cursor_start after them",
        named.len(),
        shown.join(", ")
    ))
}

/// The partition cursor values of the files the table holds (`held`, by name), read from their names below `request.location` as a listed file's are from its key, whether or not they are still listed.
pub(crate) fn held_values(
    request: &FileSelection<'_>,
    held: &HashMap<&str, Vec<&str>>,
) -> HashSet<String> {
    let mut values: HashSet<String> = HashSet::new();
    let Some((column, _)) = request.cursor else {
        return values;
    };
    for name in held.keys() {
        let Some(relative_key) = name.strip_prefix(request.location) else {
            continue;
        };
        let file = StoredFile {
            path: object_store::path::Path::from(relative_key),
            relative_key: relative_key.to_owned(),
            size: 0,
            etag: None,
            modified_ms: 0,
            member: None,
        };
        let (Some(data), _) = data_file(file, request.paths) else {
            continue;
        };
        values.extend(
            data.partitions
                .into_iter()
                .find(|(key, _)| key == column)
                .map(|(_, value)| value),
        );
    }
    values
}
