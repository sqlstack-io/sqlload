//! What a model's sink's full `replace` leaves out of the table it builds when the model no longer has a column.

use crate::adapters::clickhouse::main::session::_planned_removals::planned_removals;
use crate::adapters::contract::models::WriteMode;
use crate::adapters::dispatch::models::Destination;
use crate::kept_tables::main::adopts::adopts;
use crate::loader::errors::LoaderError;
use crate::loader::models::TableSpec;
use crate::schema_plan::main::removed_columns::removed_columns;
use crate::schema_plan::models::{Blocked, LiveColumn, SchemaPlan, TableAction};

/// `schema` (unless already blocked) with what a model's sink's full `replace` into its existing table (`live` its columns) leaves out of the table it builds: the live columns it no longer writes, other than the load's own and those it excludes, and what uses them; blocked when a key, sampling key or computed column using one can't leave it. Only ClickHouse plans removals; every other warehouse keeps such columns. Other loads and strategies keep such columns, as their old rows hold values, and so does a table the load adopts, which it never changes.
pub async fn with_removals(
    destination: &Destination,
    spec: &TableSpec,
    (mode, live): (&WriteMode, Option<&[LiveColumn]>),
    mut schema: SchemaPlan,
) -> Result<SchemaPlan, LoaderError> {
    let replaces = *mode == WriteMode::Replace && spec.session_source() && schema.blocked.is_none();
    let Some(live) = live.filter(|live| replaces && !adopts(spec, Some(live))) else {
        return Ok(schema);
    };
    let removed = removed_columns(
        live,
        &schema.write_columns,
        (spec.warehouse, spec.compat, &spec.excluded_columns),
    );
    let planned = match destination {
        Destination::ClickHouse(clickhouse) if !removed.is_empty() => {
            planned_removals(clickhouse, spec, &removed).await?
        }
        _ => Ok(Vec::new()),
    };
    let changes = match planned {
        Ok(changes) => changes,
        Err(reasons) => {
            return Ok(SchemaPlan {
                action: TableAction::Unchanged,
                write_columns: Vec::new(),
                narrowed: Vec::new(),
                warnings: Vec::new(),
                blocked: Some(Blocked {
                    reasons,
                    fix_flag: None,
                }),
            });
        }
    };
    schema.action = match (schema.action, changes.is_empty()) {
        (action, true) => action,
        (TableAction::Alter(mut existing), false) => {
            existing.extend(changes);
            TableAction::Alter(existing)
        }
        (_, false) => TableAction::Alter(changes),
    };
    Ok(schema)
}
