use crate::batch_plan::models::FileGroup;
use crate::files_source::models::FilesRead;
use crate::loader::models::TableSpec;
use crate::project::models::OnMissingPartitions;

/// A `delete_insert`'s `groups` of `read`'s files with, under `on_missing_partitions = "delete"`, the missing partitions' values in the first group's, so the commit loading its partitions deletes their rows too.
pub fn with_missing(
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
