use std::collections::BTreeMap;

use crate::file_store::models::StoredFile;
use crate::files_source::_helpers::plan::partitions::data_file;
use crate::files_source::_helpers::plan::window::{in_window, integer_order};
use crate::files_source::models::{FileSelection, MissingPartition};

/// The partitions of `request`'s range (`from <= value < to` of its partition cursor) that the table holds rows of, by the names of the files it loaded them from and their row counts (`held`), and that no file listed in the folder holds, in value order; none without a partition cursor.
pub(crate) fn missing_partitions(
    request: &FileSelection<'_>,
    held: &[(String, u64)],
) -> Result<Vec<MissingPartition>, String> {
    let Some((column, column_type)) = request.cursor else {
        return Ok(Vec::new());
    };
    let value_of = |relative_key: &str| {
        let file = StoredFile {
            path: object_store::path::Path::from(relative_key),
            relative_key: relative_key.to_owned(),
            size: 0,
            etag: None,
            modified_ms: 0,
            member: None,
        };
        let (data, _) = data_file(file, request.paths);
        data.and_then(|data| {
            (data.partitions.into_iter())
                .find(|(key, _)| key == column)
                .map(|(_, value)| value)
        })
    };
    let listed: Vec<String> = (request.files.iter())
        .filter_map(|data| value_of(&data.file.relative_key))
        .collect();
    let mut missing: BTreeMap<(i64, String), u64> = BTreeMap::new();
    for (name, rows) in held {
        let Some(value) = name.strip_prefix(request.location).and_then(value_of) else {
            continue;
        };
        if listed.contains(&value) || !in_window(&value, column_type, request.from, request.to)? {
            continue;
        }
        *missing
            .entry((integer_order(&value, column_type)?, value))
            .or_default() += rows;
    }
    Ok(missing
        .into_iter()
        .map(|((_, value), rows)| MissingPartition { value, rows })
        .collect())
}
