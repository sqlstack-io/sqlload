//! What a files table's load does with loaded files that changed since and with partitions whose files left its folder.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::text_values::text_values;
use crate::batch_plan::models::FileGroup;
use crate::files_source::_helpers::plan::missing::missing_partitions;
use crate::files_source::constants::{SOURCE_FILE_COLUMN, VERSION_SEPARATOR};
use crate::files_source::models::{DataFile, FileSelection, FilesRead, MissingPartition};
use crate::loader::_helpers::sources::{FilesPlanRequest, LoadedSource, live_has};
use crate::loader::constants::MISSING_LABEL;
use crate::loader::errors::LoaderError;
use crate::loader::models::{CommitRange, PlanDetail, TablePlan, TableSpec};
use crate::project::models::{OnChangedFiles, OnMissingPartitions, WriteStrategy};

/// Whether the table's load replaces the rows of files it loaded before that changed since (`on_changed_files = "replace"`, with such files planned).
pub(crate) fn replaces_changed(table: &TablePlan) -> bool {
    table.spec.file_changes.changed == OnChangedFiles::Replace
        && (table.files.as_ref()).is_some_and(|read| !read.changed.is_empty())
}

/// What the commit of a group's `files` (no partition values) replaces: under `on_changed_files = "replace"`, the rows of those of them loaded before at another version, else what the plan planned.
pub(crate) fn replaced_files(table: &TablePlan, files: &[DataFile]) -> CommitRange {
    let Some(read) = table.files.as_ref().filter(|_| replaces_changed(table)) else {
        return CommitRange::Planned;
    };
    let location = (table.spec.files.as_ref()).map(|files| files.location.to_string());
    let names: Vec<String> = files
        .iter()
        .map(|data| {
            format!(
                "{}{}",
                location.as_deref().unwrap_or_default(),
                data.file.relative_key
            )
        })
        .filter(|name| read.changed.iter().any(|changed| changed.name == *name))
        .collect();
    match names.is_empty() {
        true => CommitRange::Planned,
        false => CommitRange::Files(names),
    }
}

/// The partitions of a `delete_insert`'s range (on a partition cursor, not by `replace_key`) that the table holds rows of and the folder holds no files of, with the warning `on_missing_partitions = "warn"` gives; or why `"delete"` refuses: the range holds no file (`chosen`) at all, more likely a wrong `path` or a failed export than partitions emptied on purpose. None under `"ignore"`, `--reload`, for other tables, and before the table holds `_sqlload_source_file`.
pub(crate) async fn missing_in_range(
    request: &FilesPlanRequest<'_>,
    selection: &FileSelection<'_>,
    chosen: &[DataFile],
) -> Result<Result<(Vec<MissingPartition>, Option<String>), String>, LoaderError> {
    let spec = request.spec;
    let setting = spec.file_changes.missing;
    let checked = spec.strategy == WriteStrategy::DeleteInsert
        && selection.cursor.is_some()
        && spec.replace_key.is_empty()
        && setting != OnMissingPartitions::Ignore
        && !request.options.reload
        && live_has(request.live, SOURCE_FILE_COLUMN);
    let LoadedSource::Query(destination) = request.loaded else {
        return Ok(Ok((Vec::new(), None)));
    };
    if !checked {
        return Ok(Ok((Vec::new(), None)));
    }
    let query = sql_adapter(spec.warehouse)
        .render_file_rows_query((&spec.destination, &spec.layout), SOURCE_FILE_COLUMN);
    let held: Vec<(String, u64)> = (text_values(destination, query).await?.into_iter())
        .filter_map(|text| {
            let (name, rows) = text.rsplit_once(VERSION_SEPARATOR)?;
            Some((name.to_owned(), rows.trim().parse().ok()?))
        })
        .collect();
    let missing = match missing_partitions(selection, &held) {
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
    let warning = (setting == OnMissingPartitions::Warn).then(|| {
        format!(
            "{counted}, so the rows stay; set on_missing_partitions = \"delete\" to delete those rows, or \"ignore\" if old files leave the folder on purpose; a Parquet file with no rows in a partition's folder clears that partition alone"
        )
    });
    Ok(Ok((missing, warning)))
}

/// A `delete_insert`'s `groups` of `read`'s files with, under `on_missing_partitions = "delete"`, the missing partitions' values in the first group's, so the commit loading its partitions deletes their rows too.
pub(crate) fn with_missing(
    spec: &TableSpec,
    read: &FilesRead,
    mut groups: Vec<FileGroup>,
) -> Vec<FileGroup> {
    let deletes = spec.file_changes.missing == OnMissingPartitions::Delete;
    if let Some(first) = groups.first_mut().filter(|_| deletes) {
        first
            .values
            .extend(read.missing.iter().map(|missing| missing.value.clone()));
    }
    groups
}

/// The plan's details on a files table's changed files and missing partitions: a note on each loaded file it reads again at another version and what `on_changed_files` does with the rows loaded from it before, a note on the partitions of its range that `on_missing_partitions = "delete"` deletes, and the `missing` detail listing every missing partition, which only `plan -v` and `--json` show.
pub(crate) fn change_details(table: &TablePlan) -> Vec<PlanDetail> {
    let (Some(read), changes) = (table.files.as_ref(), table.spec.file_changes) else {
        return Vec::new();
    };
    let does = match changes.changed {
        OnChangedFiles::Replace => {
            "replace the ones loaded from it before (on_changed_files = \"replace\")"
        }
        _ => "load beside the ones loaded from it before (on_changed_files = \"append\")",
    };
    let mut details: Vec<PlanDetail> = (read.changed.iter())
        .map(|file| PlanDetail {
            label: "note".to_owned(),
            text: format!(
                "{} changed since it loaded (version {} is now {}); its rows {does}",
                file.key,
                file.was.join(", "),
                file.version
            ),
        })
        .collect();
    let Some(cursor) = table
        .spec
        .cursor
        .as_ref()
        .filter(|_| !read.missing.is_empty())
    else {
        return details;
    };
    if changes.missing == OnMissingPartitions::Delete {
        details.push(PlanDetail {
            label: "note".to_owned(),
            text: format!(
                "deletes the rows of {}, which the folder holds no files of (on_missing_partitions = \"delete\")",
                MissingPartition::shown(&cursor.column, &read.missing)
            ),
        });
    }
    details.push(PlanDetail {
        label: MISSING_LABEL.to_owned(),
        text: (read.missing.iter())
            .map(|partition| {
                format!(
                    "{}={} ({} rows)",
                    cursor.column, partition.value, partition.rows
                )
            })
            .collect::<Vec<String>>()
            .join(", "),
    });
    details
}
