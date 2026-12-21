//! The table a relayout renames out of the way.

use crate::adapters::bigquery::constants::RELAYOUT_SUFFIX;

/// The project, dataset and table a relayout's ``ALTER TABLE `p`.`d`.`t` RENAME TO `t__sqlload_relayout` `` renames, as `render_swap` writes it, its project `project` when the name has none (a target without `database`); `None` for any other statement.
pub(crate) fn relayout_rename(statement: &str, project: &str) -> Option<[String; 3]> {
    let (name, renamed) = statement
        .strip_prefix("ALTER TABLE ")?
        .split_once(" RENAME TO ")?;
    if !renamed.trim_matches('`').ends_with(RELAYOUT_SUFFIX) {
        return None;
    }
    let parts: Vec<&str> = name
        .strip_prefix('`')?
        .strip_suffix('`')?
        .split("`.`")
        .collect();
    match parts.as_slice() {
        [project, dataset, table] => Some([
            (*project).to_owned(),
            (*dataset).to_owned(),
            (*table).to_owned(),
        ]),
        [dataset, table] => Some([
            project.to_owned(),
            (*dataset).to_owned(),
            (*table).to_owned(),
        ]),
        _ => None,
    }
}
