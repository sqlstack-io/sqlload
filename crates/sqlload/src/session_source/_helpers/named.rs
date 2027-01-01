//! A `session` source's query tables, and their plans, from the column names its caller gave (`PlanOptions::session_columns`).

use crate::column_types::models::ColumnType;
use crate::kept_tables::main::write_refusal::write_refusal;
use crate::loader::constants::{NAMED_PLAN_REPLACES_ONLY, UNTYPED_SESSION_COLUMN};
use crate::loader::models::{PlanOptions, TableSpec};
use crate::postgres_source::models::{PgType, SourceColumn, SourceTable};
use crate::project::models::{SourceConfig, WriteStrategy};
use crate::schema_plan::models::{
    Blocked, ColumnOrigin, DesiredColumn, LiveColumn, SchemaPlan, TableAction,
};

/// One table per query table of `source`, its columns `names`, untyped.
pub(crate) fn named_tables(source: &SourceConfig, names: &[String]) -> Vec<SourceTable> {
    source
        .tables
        .iter()
        .filter(|(_, table)| table.sql.is_some())
        .map(|(name, _)| SourceTable {
            schema: String::new(),
            name: name.clone(),
            columns: named_columns(names),
            primary_key: Vec::new(),
            indexed_columns: Vec::new(),
            estimated_rows: -1,
            estimated_bytes: -1,
            split_pages: None,
            comment: None,
            listed_keys: Vec::new(),
            other_location: None,
        })
        .collect()
}

/// A query table's columns the caller named, untyped.
fn named_columns(names: &[String]) -> Vec<SourceColumn> {
    names.iter().map(String::as_str).map(named_column).collect()
}

/// A query table's column the caller named, untyped.
fn named_column(name: &str) -> SourceColumn {
    SourceColumn {
        name: name.to_owned(),
        postgres_type: String::new(),
        pg_type: PgType::Other,
        column_type: Err(UNTYPED_SESSION_COLUMN.to_owned()),
        nullable: true,
        source_spelling: None,
        repeat_of: None,
    }
}

/// Why `spec`'s table can't plan from its columns' names (`live` its columns): a refusal its load plans before reading its source, or a write other than a full `replace`; `None` when it can.
pub(crate) fn refusals(
    spec: &TableSpec,
    live: Option<&[LiveColumn]>,
    options: &PlanOptions,
) -> Option<Vec<String>> {
    let replaces =
        spec.strategy == WriteStrategy::Replace && spec.cursor.is_none() && !options.reload;
    let reasons: Vec<String> = write_refusal(spec, live, options)
        .into_iter()
        .chain(spec.setting_problems.iter().cloned())
        .chain((!replaces).then(|| NAMED_PLAN_REPLACES_ONLY.to_owned()))
        .collect();
    (!reasons.is_empty()).then_some(reasons)
}

/// `spec`'s columns under the names its load writes, untyped.
pub(crate) fn loaded_names(spec: &TableSpec) -> Vec<DesiredColumn> {
    spec.source_table
        .columns
        .iter()
        .map(|column| DesiredColumn {
            name: column.name.clone(),
            column_type: ColumnType::Text,
            origin: ColumnOrigin::Queried,
        })
        .collect()
}

/// A plan that writes nothing, blocked by `reasons` (none: not blocked).
pub(crate) fn blocked(reasons: Vec<String>) -> SchemaPlan {
    SchemaPlan {
        action: TableAction::Unchanged,
        write_columns: Vec::new(),
        narrowed: Vec::new(),
        warnings: Vec::new(),
        blocked: Some(Blocked {
            reasons,
            fix_flag: None,
        }),
    }
}
