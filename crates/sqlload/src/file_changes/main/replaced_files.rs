use std::collections::HashSet;

use crate::file_changes::main::replaces_changed::replaces_changed;
use crate::files_source::models::DataFile;
use crate::loader::models::{CommitRange, TablePlan};

/// What the commit of a group's `files` (no partition values) replaces: under `on_changed_files = "replace"`, the rows of those of them loaded before at another version, else what the plan planned.
pub fn replaced_files(table: &TablePlan, files: &[DataFile]) -> CommitRange {
    let Some(read) = table.files.as_ref().filter(|_| replaces_changed(table)) else {
        return CommitRange::Planned;
    };
    let location = (table.spec.files.as_ref()).map(|files| files.location.to_string());
    let changed: HashSet<&str> = read.changed.iter().map(|file| file.name.as_str()).collect();
    let names: Vec<String> = files
        .iter()
        .map(|data| {
            format!(
                "{}{}",
                location.as_deref().unwrap_or_default(),
                data.file.relative_key
            )
        })
        .filter(|name| changed.contains(name.as_str()))
        .collect();
    match names.is_empty() {
        true => CommitRange::Planned,
        false => CommitRange::Files(names),
    }
}
