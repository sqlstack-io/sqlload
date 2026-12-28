use crate::files_source::models::MissingPartition;
use crate::loader::constants::MISSING_LABEL;
use crate::loader::models::{PlanDetail, TablePlan};
use crate::project::models::{OnChangedFiles, OnMissingPartitions};

/// The plan's details on a files table's changed files and missing partitions: a note on each loaded file it reads again at another version and what `on_changed_files` does with the rows loaded from it before, a note on the partitions of its range that `on_missing_partitions = "delete"` deletes, and the `missing` detail listing every missing partition, which only `plan -v` and `--json` show.
pub fn change_details(table: &TablePlan) -> Vec<PlanDetail> {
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
