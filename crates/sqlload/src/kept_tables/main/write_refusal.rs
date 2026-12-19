//! The writes refused before a table is read or written: into a table a load adopts, and `--reload` where SQLLoad never drops and recreates a table.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::cdc::constants::CDC_RELOAD_PROBLEM;
use crate::kept_tables::_helpers::unloadable::unloadable;
use crate::kept_tables::main::adopts::adopts;
use crate::loader::constants::KEPT_TABLES_RELOAD_PROBLEM;
use crate::loader::models::{PlanOptions, TableSpec};
use crate::project::models::WriteStrategy;
use crate::schema_plan::models::LiveColumn;

/// Why `spec` can't be written into its table (`live` its columns, `None` when it does not exist) as planned, before anything is read or written: into a table the load adopts (see [`adopted_refusal`]), or by a `--reload` that would drop and recreate a table SQLLoad never does.
pub fn write_refusal(
    spec: &TableSpec,
    live: Option<&[LiveColumn]>,
    options: &PlanOptions,
) -> Option<String> {
    adopted_refusal(spec, live, options)
        .or_else(|| reload_refusal(spec, options).map(str::to_owned))
}

/// Why SQLLoad won't load `spec` into the existing table it adopts (see [`adopts`]), refused here, the one place, at plan time: every write that would replace its rows or the table itself (`replace`, `delete_insert` by cursor range or `replace_key`, any `postgres_cdc` load, `--reload`), and every one that would lose rows other writers add meanwhile or needs `_sqlload_*` columns the table lacks (see [`unloadable`]); `append` and `merge` load it otherwise.
fn adopted_refusal(
    spec: &TableSpec,
    live: Option<&[LiveColumn]>,
    options: &PlanOptions,
) -> Option<String> {
    if !adopts(spec, live) {
        return None;
    }
    let (why, fix) = match (options.reload, spec.cdc.is_some(), spec.strategy) {
        (true, _, _) => (
            "--reload would drop and recreate it".to_owned(),
            "load it without --reload",
        ),
        (false, true, _) => (
            "SQLLoad loads no postgres_cdc table into such a table, as its snapshot would replace all of its rows".to_owned(),
            "load it into a table SQLLoad creates",
        ),
        (false, false, WriteStrategy::Replace) => (
            "write_strategy replace would replace all of its rows".to_owned(),
            "load it with write_strategy = \"append\" or \"merge\"",
        ),
        (false, false, WriteStrategy::DeleteInsert) if !spec.replace_key.is_empty() => (
            "write_strategy delete_insert would replace the rows of every replace_key value it loads".to_owned(),
            "load it with write_strategy = \"append\" or \"merge\"",
        ),
        (false, false, WriteStrategy::DeleteInsert) => (
            "write_strategy delete_insert would replace the rows of every cursor range it reads".to_owned(),
            "load it with write_strategy = \"append\" or \"merge\"",
        ),
        (false, false, WriteStrategy::Append | WriteStrategy::Merge) => unloadable(spec)?,
    };
    let name = sql_adapter(spec.warehouse).render_display_name(&spec.destination);
    Some(format!(
        "{name} exists and SQLLoad didn't create it; {why}, so SQLLoad won't load it yet. Fix: {fix}"
    ))
}

/// Why `--reload` cannot run for `spec`: a CDC table's, or one on a warehouse that keeps tables, which never drops and recreates one.
fn reload_refusal(spec: &TableSpec, options: &PlanOptions) -> Option<&'static str> {
    match (spec.cdc.is_some(), options.reload) {
        (true, true) => Some(CDC_RELOAD_PROBLEM),
        (false, true) if sql_adapter(spec.warehouse).keeps_tables() => {
            Some(KEPT_TABLES_RELOAD_PROBLEM)
        }
        _ => None,
    }
}
