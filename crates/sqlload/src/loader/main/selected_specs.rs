//! The settings of every selected table, without reading any destination.

use crate::loader::_helpers::python::python_table;
use crate::loader::_helpers::resolve::selected;
use crate::loader::_helpers::resolve::{ambiguous_selectors, spec_names, unmatched_selectors};
use crate::loader::_helpers::sources::scoped_tables;
use crate::loader::_helpers::table_plan::{desired_columns, read_columns};
use crate::loader::errors::LoaderError;
use crate::loader::models::{PlanOptions, SelectedTable, SelectedTables, TableSpec};
use crate::project::models::ProjectConfig;

/// Each source's tables resolved to their settings (with their files, or the module declaring a Python table) and narrowed to the selection in `options`, each with the columns its source would load (read from what was listed, nothing more); a source that cannot list its tables, a table with bad settings and a selector that matches nothing are problems, not errors; a source's problems count only when the selection takes something from it (see [`scoped_tables`]).
pub async fn selected_specs(
    project: &ProjectConfig,
    options: &PlanOptions,
) -> Result<SelectedTables, LoaderError> {
    let mut chosen = SelectedTables::default();
    let mut names: Vec<String> = Vec::new();
    let mut listed: Vec<TableSpec> = Vec::new();
    for (source_name, source) in &project.sources {
        let (resolved, files) =
            match scoped_tables((project, options), (source_name, source)).await? {
                Ok(found) => found,
                Err(problems) => {
                    chosen
                        .problems
                        .extend(problems.into_iter().map(|problem| problem.message));
                    continue;
                }
            };
        let module = project.python_modules.get(source_name);
        let paths = project.python_http_paths.get(source_name);
        chosen.problems.extend(resolved.problems);
        chosen
            .problems
            .extend(resolved.drained.filter(|drained| drained.in_scope).map(|drained| format!(
                "[sources.{}]: its folder holds no files, so there are none to read its columns from until new ones come",
                drained.skipped.source_name
            )));
        for mut spec in resolved.specs {
            spec.files = files.clone();
            spec.python = module.map(|module| python_table(module, &spec.source_table, paths));
            let picked = spec_names(&spec);
            names.extend(picked.iter().cloned());
            listed.push(spec.clone());
            if selected(options, (source_name, &picked, Some(spec.warehouse))) {
                let source_columns = read_columns(&spec).map(|read| desired_columns(&spec, &read));
                chosen.tables.push(SelectedTable {
                    spec,
                    source_columns,
                });
            }
        }
    }
    chosen
        .problems
        .extend(unmatched_selectors(project, options, (&names, &listed)));
    chosen
        .problems
        .extend(ambiguous_selectors(options, &listed));
    Ok(chosen)
}
