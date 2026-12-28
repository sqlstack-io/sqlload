use crate::adapters::contract::models::CursorRange;
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::text_values::text_values;
use crate::adapters::dispatch::models::Destination;
use crate::files_source::constants::{SOURCE_FILE_COLUMN, VERSION_SEPARATOR};
use crate::files_source::models::{DataFile, FileSelection, MissingPartition};
use crate::loader::errors::LoaderError;
use crate::loader::models::TableSpec;
use crate::project::models::OnMissingPartitions;

/// The partitions of a `delete_insert`'s range (on a partition cursor) that `spec`'s table in `destination` holds rows of and the folder holds no files of, with the warning `on_missing_partitions = "warn"` gives (which says the rows go when a range given by `--start-cursor` or `--end-cursor` holds no files, as such a load clears its range); or why `"delete"` refuses: the range holds no file (`chosen`) at all, more likely a wrong `path` or a failed export than partitions emptied on purpose.
pub async fn missing_in_range(
    (spec, destination): (&TableSpec, &Destination),
    (selection, ranged): (&FileSelection<'_>, bool),
    chosen: &[DataFile],
) -> Result<Result<(Vec<MissingPartition>, Option<String>), String>, LoaderError> {
    let setting = spec.file_changes.missing;
    let range = (spec.cursor.as_ref().zip(selection.cursor)).map(|(cursor, (_, column_type))| {
        CursorRange {
            column: cursor.column.as_str(),
            column_type,
            from: selection.from,
            to: selection.to,
        }
    });
    let query = sql_adapter(spec.warehouse).render_file_rows_query(
        (&spec.destination, &spec.layout),
        SOURCE_FILE_COLUMN,
        range,
    );
    let held: Result<Vec<(String, u64)>, String> = (text_values(destination, query).await?)
        .into_iter()
        .map(|text| {
            let (name, rows) = (text.rsplit_once(VERSION_SEPARATOR))
                .ok_or_else(|| format!("a file row without its row count: {text:?}"))?;
            let rows = (rows.trim().parse::<u64>())
                .map_err(|error| format!("{name} has row count {rows:?}: {error}"))?;
            Ok((name.to_owned(), rows))
        })
        .collect();
    let missing = match held.and_then(|held| selection.missing_partitions(&held)) {
        Ok(missing) => missing,
        Err(problem) => return Ok(Err(problem)),
    };
    let column = selection
        .cursor
        .map(|(column, _)| column)
        .unwrap_or_default();
    let listed = MissingPartition::shown(column, &missing);
    if missing.is_empty() {
        return Ok(Ok((missing, None)));
    }
    if setting == OnMissingPartitions::Delete && chosen.is_empty() {
        return Ok(Err(format!(
            "on_missing_partitions = \"delete\" would delete {listed}, but no file of the range is in the folder, which more likely means a wrong path or a failed export; nothing was deleted. Check the folder, or delete the rows by hand"
        )));
    }
    let counted = match missing.as_slice() {
        [first, .., last] => format!(
            "{} partitions have rows in the table but no files ({column} {} to {})",
            missing.len(),
            first.value,
            last.value
        ),
        _ => {
            let value = missing.first().map(|partition| partition.value.as_str());
            format!(
                "1 partition has rows in the table but no files ({column}={})",
                value.unwrap_or_default()
            )
        }
    };
    let outcome = match chosen.is_empty() && ranged {
        true => {
            "and the range given by --start-cursor or --end-cursor holds no files, so the load clears it, deleting their rows; check the folder and the range if those rows should stay"
        }
        false => {
            "so the rows stay; set on_missing_partitions = \"delete\" to delete those rows, or \"ignore\" if old files leave the folder on purpose; a Parquet file with no rows in a partition's folder clears that partition alone"
        }
    };
    let warning = (setting == OnMissingPartitions::Warn).then(|| format!("{counted}, {outcome}"));
    Ok(Ok((missing, warning)))
}
