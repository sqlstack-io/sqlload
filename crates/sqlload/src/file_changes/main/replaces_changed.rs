use crate::loader::models::TablePlan;
use crate::project::models::OnChangedFiles;

/// Whether the table's load replaces the rows of files it loaded before that changed since (`on_changed_files = "replace"`, with such files planned).
pub fn replaces_changed(table: &TablePlan) -> bool {
    table.spec.file_changes.changed == OnChangedFiles::Replace
        && (table.files.as_ref()).is_some_and(|read| !read.changed.is_empty())
}
