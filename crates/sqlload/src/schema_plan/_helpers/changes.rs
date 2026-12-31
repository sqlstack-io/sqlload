use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::main::is_variant::is_variant;
use crate::column_types::main::widened_type::widened_type;
use crate::column_types::models::{ColumnType, TypeFit, Warehouse};
use crate::project::models::{Contract, OnSchemaChange, Policy};
use crate::schema_plan::constants::ALLOW_REBUILD_FLAG;
use crate::schema_plan::models::{
    ColumnChange, ColumnOrigin, DesiredColumn, LiveColumn, SchemaRules,
};

/// What one desired column needs from the live table.
#[derive(Debug, Default)]
pub(crate) struct ColumnDecision {
    pub(crate) change: Option<ColumnChange>,
    /// Write the column's values (false when `on_schema_change = "ignore"` drops a new field).
    pub(crate) write: bool,
    pub(crate) warning: Option<String>,
    pub(crate) problem: Option<String>,
    pub(crate) fix_flag: Option<&'static str>,
    /// The narrower live column the column's 64-bit integers load into as they are, which SQLLoad checks their values against, and whether `auto_widen` would widen it instead (as [`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed) holds them).
    pub(crate) narrowed: Option<(LiveColumn, bool)>,
}

/// The live column for the desired column `name`: the one of exactly the name the warehouse stores, else one matching when case is ignored.
pub(crate) fn live_column<'a>(
    live: &'a [LiveColumn],
    name: &str,
    warehouse: Warehouse,
) -> Option<&'a LiveColumn> {
    let stored = sql_adapter(warehouse).stored_name(name);
    live.iter()
        .find(|column| column.name == stored)
        .or_else(|| {
            live.iter()
                .find(|column| column.name.eq_ignore_ascii_case(name))
        })
}

/// The decision for a desired column the live table lacks.
pub(crate) fn missing_column(column: &DesiredColumn, rules: SchemaRules) -> ColumnDecision {
    let add = || ColumnChange::Add {
        column: column.clone(),
        sql_type: sql_adapter(rules.warehouse)
            .render_loader_logical_type(&column.column_type)
            .sql,
    };
    let declared = matches!(
        column.origin,
        ColumnOrigin::Pinned | ColumnOrigin::Metadata | ColumnOrigin::Constant
    );
    match rules.on_schema_change {
        _ if declared => ColumnDecision {
            change: Some(add()),
            write: true,
            ..ColumnDecision::default()
        },
        OnSchemaChange::AppendNewColumns => ColumnDecision {
            change: Some(add()),
            write: true,
            ..ColumnDecision::default()
        },
        OnSchemaChange::Ignore => ColumnDecision {
            warning: Some(format!(
                "new field {} is not loaded (on_schema_change = \"ignore\")",
                column.name
            )),
            ..ColumnDecision::default()
        },
        OnSchemaChange::Fail => ColumnDecision {
            problem: Some(format!(
                "new field {} is not in the table and on_schema_change = \"fail\"",
                column.name
            )),
            ..ColumnDecision::default()
        },
    }
}

/// The decision for a desired column the live table has.
pub(crate) fn existing_column(
    column: &DesiredColumn,
    live: &LiveColumn,
    rules: SchemaRules,
) -> ColumnDecision {
    let written = ColumnDecision {
        write: true,
        ..ColumnDecision::default()
    };
    let adapter = sql_adapter(rules.warehouse);
    let as_text = !rules.infer_types
        && column.column_type == ColumnType::Text
        && !matches!(
            live.column_type,
            ColumnType::Json | ColumnType::Array(_) | ColumnType::Native(_) | ColumnType::Binary
        );
    let json_switch = matches!(
        (&column.column_type, &live.column_type),
        (desired, ColumnType::Json) if is_variant(desired)
    ) || matches!(
        (&column.column_type, &live.column_type),
        (ColumnType::Json, live) if is_variant(live)
    );
    let widenable = column.origin != ColumnOrigin::Pinned;
    let checked_into_narrower = (checked_integer(column, live)
        && !(widenable && rules.auto_widen && adapter.runs_sql()))
        || checked_time(column, live, rules.warehouse);
    let fit = match adapter.type_fit(&column.column_type, &live.column_type) {
        _ if checked_into_narrower => TypeFit::Fits,
        TypeFit::Incompatible if json_switch => {
            TypeFit::NeedsRebuild(adapter.render_loader_logical_type(&column.column_type).sql)
        }
        TypeFit::Incompatible if as_text => {
            let sql = adapter.render_loader_logical_type(&ColumnType::Text).sql;
            match adapter.widens_in_place(&live.column_type, &ColumnType::Text) {
                true => TypeFit::WidenInPlace(sql),
                false => TypeFit::NeedsRebuild(sql),
            }
        }
        fit => fit,
    };
    let narrower = column.origin == ColumnOrigin::Pinned
        && fit == TypeFit::Fits
        && !checked_into_narrower
        && !(column.column_type == ColumnType::Int32 && live.column_type == ColumnType::Int)
        && !matches!(
            column.column_type,
            ColumnType::Native(_) | ColumnType::Array(_)
        )
        && adapter.render_loader_logical_type(&column.column_type).sql
            != adapter.render_loader_logical_type(&live.column_type).sql;
    if narrower {
        let rebuilds = !adapter.keeps_tables() && !rules.cdc;
        let (held_in, pin, remedy) = match (adapter.runs_sql(), rebuilds) {
            (false, _) => (
                "the existing files",
                "the files' type",
                "rewrite every file at the pinned type with --reload (--resnapshot for a postgres_cdc table)",
            ),
            (true, false) => (
                "the table",
                "the table's type",
                "alter the column to the pinned type yourself",
            ),
            (true, true) => (
                "the table",
                "the table's type",
                "rebuild the table at the pinned type with --reload",
            ),
        };
        return ColumnDecision {
            problem: Some(format!(
                "{} is {} in {held_in} but pinned as {}, and a load never narrows a column; pin {pin} (columns = {{ {} = \"{}\" }}), or {remedy}",
                live.name, live.column_type, column.column_type, column.name, live.column_type
            )),
            ..ColumnDecision::default()
        };
    }
    if let (Some(held_by), TypeFit::WidenInPlace(sql_type) | TypeFit::NeedsRebuild(sql_type)) =
        (&live.held_by, &fit)
    {
        return ColumnDecision {
            problem: Some(format!(
                "{} ({}) is in {held_by}, and ClickHouse can't change the type of a column there, so MODIFY COLUMN {} {sql_type} would fail mid-load; pin the table's type (columns = {{ {} = \"{}\" }}), or rebuild the table with the new type with --reload",
                live.name,
                live.column_type,
                adapter.render_identifier(&live.name),
                column.name,
                live.column_type
            )),
            ..ColumnDecision::default()
        };
    }
    let retyped = as_text || json_switch;
    let target = match &fit {
        TypeFit::WidenInPlace(sql) | TypeFit::NeedsRebuild(sql) if !retyped => Some(sql),
        _ => None,
    };
    let holding = widened_type(&column.column_type, &live.column_type)
        .unwrap_or_else(|| column.column_type.clone());
    let pinned_past = column.origin == ColumnOrigin::Pinned
        && adapter.runs_sql()
        && target
            .is_some_and(|sql| *sql != adapter.render_loader_logical_type(&column.column_type).sql);
    if pinned_past {
        return ColumnDecision {
            problem: Some(format!(
                "{} is {} in the table but pinned as {}, which does not hold every {}; pin {holding} to widen it (columns = {{ {} = \"{holding}\" }})",
                live.name, live.column_type, column.column_type, live.column_type, column.name
            )),
            ..ColumnDecision::default()
        };
    }
    let widens = matches!(fit, TypeFit::WidenInPlace(_) | TypeFit::NeedsRebuild(_));
    let inferred = matches!(
        column.origin,
        ColumnOrigin::Inferred | ColumnOrigin::Queried
    );
    if widens && inferred && !retyped && adapter.runs_sql() {
        let wider = format!(
            "{} is {} in the table but {} in the source; pin the wider type to widen it, for example columns = {{ {} = \"{holding}\" }}",
            live.name, live.column_type, column.column_type, column.name
        );
        let refusal = match (rules.auto_widen, &column.column_type) {
            (false, _) => Some(format!("{wider}, or set auto_widen = true")),
            (
                true,
                ColumnType::SmallInt
                | ColumnType::Int32
                | ColumnType::Int
                | ColumnType::Decimal { .. }
                | ColumnType::TimestampTz,
            ) => None,
            (true, _) => Some(format!(
                "{wider}; auto_widen never widens to {}",
                column.column_type
            )),
        };
        if let Some(problem) = refusal {
            return ColumnDecision {
                problem: Some(problem),
                ..ColumnDecision::default()
            };
        }
    }
    match (fit, adapter.runs_sql()) {
        (TypeFit::Fits, true) if checked_into_narrower => ColumnDecision {
            narrowed: Some((live.clone(), widenable && checked_integer(column, live))),
            ..written
        },
        (TypeFit::Fits, _) => written,
        (_, false) => ColumnDecision {
            problem: Some(format!(
                "{} is {} in the existing files but {} in the source; existing files cannot be altered, so pin the files' type (columns = {{ {} = \"{}\" }}) or rewrite every file with --reload (--resnapshot for a postgres_cdc table)",
                live.name, live.column_type, column.column_type, column.name, live.column_type
            )),
            ..ColumnDecision::default()
        },
        (TypeFit::WidenInPlace(sql_type), _) => ColumnDecision {
            change: Some(ColumnChange::Widen {
                column: live.name.clone(),
                from: live.column_type.clone(),
                to: column.column_type.clone(),
                sql_type,
            }),
            ..written
        },
        (TypeFit::NeedsRebuild(sql_type), _) => rebuild(column, live, rules, sql_type),
        (TypeFit::Incompatible, _) => ColumnDecision {
            problem: Some(mismatch(column, live, rules)),
            ..ColumnDecision::default()
        },
    }
}

/// Whether `column`'s 64-bit integers load into its narrower live integer column as they are, a value the column can't hold failing the load at insert (see [`narrow_value_problem`](crate::schema_plan::main::narrow_value_problem::narrow_value_problem)): integers inferred from sampled values, which have no declared width, into a `smallint` or `int32` column, and an `int` pin into an `int32` column, which a 32-bit column read as `int` before SQLLoad read 32-bit integers apart.
pub(crate) fn checked_integer(column: &DesiredColumn, live: &LiveColumn) -> bool {
    column.column_type == ColumnType::Int
        && match column.origin {
            ColumnOrigin::Inferred => {
                matches!(live.column_type, ColumnType::SmallInt | ColumnType::Int32)
            }
            ColumnOrigin::Pinned => live.column_type == ColumnType::Int32,
            _ => false,
        }
}

/// Whether `column`'s dates or timestamps load into its live column, which holds fewer of them on `warehouse` (ClickHouse's `Date` and `DateTime64(3)`), a value it can't hold failing the load before any row is written (or, under `on_sub_millisecond = "truncate"`, a timestamp's finer digits cut).
pub(crate) fn checked_time(
    column: &DesiredColumn,
    live: &LiveColumn,
    warehouse: Warehouse,
) -> bool {
    sql_adapter(warehouse).checks_values_into(&column.column_type, &live.column_type)
}

fn rebuild(
    column: &DesiredColumn,
    live: &LiveColumn,
    rules: SchemaRules,
    sql_type: String,
) -> ColumnDecision {
    let change = ColumnChange::Rebuild {
        column: live.name.clone(),
        from: live.column_type.clone(),
        to: column.column_type.clone(),
        sql_type,
    };
    let description = format!(
        "{} {} -> {} needs a table rebuild",
        live.name, live.column_type, column.column_type
    );
    match (rules.type_change_rebuild, rules.rebuild_allowed) {
        (Policy::Allow, _) | (Policy::RequireConfirmation, true) => ColumnDecision {
            change: Some(change),
            write: true,
            ..ColumnDecision::default()
        },
        (Policy::RequireConfirmation, false) => ColumnDecision {
            problem: Some(format!(
                "{description} (type_change_rebuild = \"require_confirmation\")"
            )),
            fix_flag: Some(ALLOW_REBUILD_FLAG),
            ..ColumnDecision::default()
        },
        (Policy::Deny, _) => ColumnDecision {
            problem: Some(format!("{description}, and type_change_rebuild = \"deny\"")),
            ..ColumnDecision::default()
        },
    }
}

fn mismatch(column: &DesiredColumn, live: &LiveColumn, rules: SchemaRules) -> String {
    let unreadable_pin = matches!(live.column_type, ColumnType::Native(_)) && !rules.native_pins;
    let fix = match column.origin {
        ColumnOrigin::Pinned => "change the pinned type, or migrate the column by hand".to_owned(),
        ColumnOrigin::Constant => format!(
            "give the constant the table's type, for example {} = {{ value = \"...\", type = \"{}\" }}",
            column.name, live.column_type
        ),
        _ if unreadable_pin => format!(
            "this source can't read a column as {}, so migrate the column to a type that holds {}, for example {}, or exclude {}",
            live.column_type,
            column.column_type,
            sql_adapter(rules.warehouse)
                .render_loader_logical_type(&column.column_type)
                .sql,
            column.name
        ),
        _ => format!(
            "pin a type the table can hold, for example columns = {{ {} = \"{}\" }}",
            column.name, live.column_type
        ),
    };
    format!(
        "{} is {} in the table but {} in the source; {fix}",
        live.name, live.column_type, column.column_type
    )
}

/// The decision for `column`, given the live table's column of its name (`None` when it lacks one); `kept_as_is` when the table is one SQLLoad did not create, on a warehouse that keeps such tables as they are or under the target's `keep_existing_tables = true`.
pub(crate) fn column_decision(
    column: &DesiredColumn,
    (existing, kept_as_is): (Option<&LiveColumn>, bool),
    rules: SchemaRules,
) -> ColumnDecision {
    match (existing, kept_as_is) {
        (Some(live), true) => existing_as_is(column, live, rules),
        (None, true) => missing_as_is(column, rules),
        (Some(live), false) => existing_column(column, live, rules),
        (None, false) => missing_column(column, rules),
    }
}

/// The decision for a column of a table SQLLoad did not create, on a warehouse that keeps such tables as they are: written when the table's column of exactly the name the warehouse stores takes every value exactly, or refuses one that does not fit (failing the commit, which changes nothing); never widened, and never written where a value could be rounded.
fn existing_as_is(column: &DesiredColumn, live: &LiveColumn, rules: SchemaRules) -> ColumnDecision {
    let adapter = sql_adapter(rules.warehouse);
    let stored = adapter.stored_name(&column.name);
    let checked = checked_integer(column, live) || checked_time(column, live, rules.warehouse);
    let problem = match (
        live.name == stored,
        checked || adapter.assigns_exactly(&column.column_type, &live.column_type),
    ) {
        (false, _) => format!(
            "{} matches the table's column {} only when case is ignored, and the table's column names are case-sensitive; rename one of them, or exclude {}",
            column.name, live.name, column.name
        ),
        (true, false) => format!(
            "{} is {} in the table, which SQLLoad did not create and does not alter, and {} values would not all load exactly there; change the column's type, or exclude it",
            live.name, live.column_type, column.column_type
        ),
        (true, true) => {
            return ColumnDecision {
                write: true,
                narrowed: checked.then(|| (live.clone(), false)),
                ..ColumnDecision::default()
            };
        }
    };
    ColumnDecision {
        problem: Some(problem),
        ..ColumnDecision::default()
    }
}

/// The decision for a column a table SQLLoad did not create lacks. The `_sqlload_*` columns are never added and are left out quietly. On a warehouse that keeps tables (Postgres), under `on_schema_change = "append_new_columns"`, any other column is added as on a table SQLLoad created. Otherwise none is added: a source column is left out with a warning unless the contract or `on_schema_change = "fail"` needs it, and a constant column always fails, since rows without it could not be told apart.
fn missing_as_is(column: &DesiredColumn, rules: SchemaRules) -> ColumnDecision {
    let adds = rules.on_schema_change == OnSchemaChange::AppendNewColumns;
    if adds && !rules.keep_existing && column.origin != ColumnOrigin::Metadata {
        return missing_column(column, rules);
    }
    let kept = match (rules.keep_existing, rules.on_schema_change) {
        (true, _) | (false, OnSchemaChange::AppendNewColumns) => "does not alter",
        (false, OnSchemaChange::Ignore) => "on_schema_change = \"ignore\" keeps as it is",
        (false, OnSchemaChange::Fail) => "on_schema_change = \"fail\" keeps as it is",
    };
    let place = format!(
        "{} is not in the table, which SQLLoad did not create and {kept}",
        column.name
    );
    match (column.origin, rules.contract, rules.on_schema_change) {
        (ColumnOrigin::Metadata, _, _) => ColumnDecision::default(),
        (ColumnOrigin::Constant, _, _) => ColumnDecision {
            problem: Some(format!(
                "{place}; add it to the table, or remove it from constant_columns"
            )),
            ..ColumnDecision::default()
        },
        (ColumnOrigin::Pinned, Contract::Enforced, _) | (_, _, OnSchemaChange::Fail) => {
            ColumnDecision {
                problem: Some(format!("{place}; add it to the table, or exclude it")),
                ..ColumnDecision::default()
            }
        }
        _ => ColumnDecision {
            warning: Some(format!("{place}, so it is not loaded")),
            ..ColumnDecision::default()
        },
    }
}
