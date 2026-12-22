//! The plan refusal of columns the load's role can't add to a table SQLLoad didn't create.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::dispatch::main::session::single_text::single_text;
use crate::adapters::dispatch::models::Destination;
use crate::loader::errors::LoaderError;
use crate::loader::models::TableSpec;
use crate::schema_plan::main::owned_table::owned_table;
use crate::schema_plan::models::{Blocked, ColumnChange, LiveColumn, SchemaPlan, TableAction};

/// Why `schema`'s new columns can't be added to `spec`'s table on a warehouse that keeps tables (Postgres), a table SQLLoad didn't create (`live` its columns): `ALTER TABLE ... ADD COLUMN` needs the owner of the table and of every partition or inheritance child it adds the column to, and the load's role is not a member of some of those owners (each named with what it owns). Asked at plan, before any rows are loaded, so the load fails naming the owner instead of at its first commit. `None` when the role may add them, or when nothing is added.
async fn owner_refusal(
    spec: &TableSpec,
    (destination, live): (&Destination, Option<&[LiveColumn]>),
    schema: &SchemaPlan,
) -> Result<Option<String>, LoaderError> {
    let adapter = sql_adapter(spec.warehouse);
    let added: Vec<&str> = match &schema.action {
        TableAction::Alter(changes) => changes
            .iter()
            .filter_map(|change| match change {
                ColumnChange::Add { column, .. } => Some(column.name.as_str()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    };
    let theirs = live.is_some_and(|live| !owned_table(live, spec.compat));
    if added.is_empty() || !theirs || !adapter.keeps_tables() || schema.blocked.is_some() {
        return Ok(None);
    }
    let table =
        adapter.render_loader_value_literal(&adapter.render_qualified_name(&spec.destination));
    let query = format!(
        "WITH RECURSIVE tree(oid) AS (SELECT to_regclass({table})::oid UNION SELECT i.inhrelid FROM pg_inherits i JOIN tree ON i.inhparent = tree.oid) \
         SELECT string_agg(owns, ' or ' ORDER BY owns) FROM (SELECT format('role %I, which owns %s', pg_get_userbyid(c.relowner), \
         string_agg(format('%I.%I', n.nspname, c.relname), ', ' ORDER BY n.nspname, c.relname)) AS owns \
         FROM tree JOIN pg_class c ON c.oid = tree.oid JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE NOT pg_has_role(current_user, c.relowner, 'USAGE') GROUP BY c.relowner) owners"
    );
    let Some(owners) = single_text(destination, query).await? else {
        return Ok(None);
    };
    Ok(Some(format!(
        "the table lacks {}, which this load adds, and SQLLoad didn't create it: adding a column needs the owner of the table and of each of its partitions, and the load's role is not a member of {owners}; grant the load's role membership in each of them, have each owner add the columns with ALTER TABLE, or set on_schema_change = \"ignore\" to load without them",
        added.join(", ")
    )))
}

/// `schema`, blocked by [`owner_refusal`] when the load's role can't add its new columns: at plan, and at a replan, which adds the columns a Python table's data or new files show mid-load.
pub async fn owner_checked(
    spec: &TableSpec,
    (destination, live): (&Destination, Option<&[LiveColumn]>),
    schema: SchemaPlan,
) -> Result<SchemaPlan, LoaderError> {
    Ok(
        match owner_refusal(spec, (destination, live), &schema).await? {
            Some(problem) => SchemaPlan {
                action: TableAction::Unchanged,
                write_columns: Vec::new(),
                narrowed: Vec::new(),
                warnings: Vec::new(),
                blocked: Some(Blocked {
                    reasons: vec![problem],
                    fix_flag: None,
                }),
            },
            None => schema,
        },
    )
}
