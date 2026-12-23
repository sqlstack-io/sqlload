//! Decide a table's schema changes for one load.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::ColumnType;
use crate::project::models::Contract;
use crate::schema_plan::_helpers::changes::{ColumnDecision, column_decision, live_column};
use crate::schema_plan::main::owned_table::owned_table;
use crate::schema_plan::models::{
    Blocked, ColumnChange, ColumnOrigin, DesiredColumn, LiveColumn, SchemaPlan, SchemaRules,
    TableAction,
};

/// Compare `desired` with the `live` table (`None` when it does not exist yet) under `rules`.
pub fn plan_schema(
    desired: &[DesiredColumn],
    live: Option<&[LiveColumn]>,
    rules: SchemaRules,
) -> SchemaPlan {
    let mut warnings: Vec<String> = Vec::new();
    let mut kept: Vec<&DesiredColumn> = Vec::with_capacity(desired.len());
    for column in desired {
        let undeclared = matches!(
            column.origin,
            ColumnOrigin::Source | ColumnOrigin::Inferred | ColumnOrigin::Queried
        );
        if rules.contract == Contract::Enforced && undeclared {
            warnings.push(format!(
                "{} is not in the enforced contract and is not loaded",
                column.name
            ));
        } else {
            kept.push(column);
        }
    }
    let Some(live) = live else {
        return SchemaPlan {
            action: TableAction::Create,
            write_columns: kept
                .into_iter()
                .map(|column| promoted(column, None))
                .collect(),
            narrowed: Vec::new(),
            warnings,
            blocked: None,
        };
    };
    let kept_as_is = !owned_table(live, rules.compat)
        && (rules.keep_existing || sql_adapter(rules.warehouse).keeps_tables());
    let mut changes: Vec<ColumnChange> = Vec::new();
    let mut write_columns: Vec<DesiredColumn> = Vec::new();
    let mut narrowed: Vec<(String, LiveColumn, bool)> = Vec::new();
    let mut problems: Vec<String> = Vec::new();
    let mut fix_flag: Option<&'static str> = None;
    let mut unflagged: bool = false;
    for column in kept {
        let existing = live_column(live, &column.name, rules.warehouse);
        let column = promoted(column, existing);
        let decision: ColumnDecision = column_decision(&column, (existing, kept_as_is), rules);
        (fix_flag, unflagged) = joined_flag((fix_flag, unflagged), &decision);
        changes.extend(decision.change);
        warnings.extend(decision.warning);
        problems.extend(decision.problem);
        if decision.write {
            narrowed.extend(
                (decision.narrowed).map(|(live, widenable)| (column.name.clone(), live, widenable)),
            );
            write_columns.push(column);
        }
    }
    SchemaPlan {
        action: match changes.is_empty() {
            true => TableAction::Unchanged,
            false => TableAction::Alter(changes),
        },
        write_columns,
        narrowed,
        warnings,
        blocked: (!problems.is_empty()).then_some(Blocked {
            reasons: problems,
            fix_flag,
        }),
    }
}

/// `column` as the load writes it: an `int32` it didn't pin is an `int` unless the live column is an `int32` too, so a table it creates, a column it adds and a column it compares with a wider live one are as they were before SQLLoad read 32-bit integers apart.
fn promoted(column: &DesiredColumn, live: Option<&LiveColumn>) -> DesiredColumn {
    let unpinned = column.origin != ColumnOrigin::Pinned;
    let held = live.is_some_and(|live| live.column_type == ColumnType::Int32);
    match (&column.column_type, unpinned, held) {
        (ColumnType::Int32, true, false) => DesiredColumn {
            column_type: ColumnType::Int,
            ..column.clone()
        },
        _ => column.clone(),
    }
}

/// The flag naming the fix for every problem so far, after `decision`, and whether any problem has none, which clears the flag for good: a flag that fixes only some columns would leave the rest blocked.
fn joined_flag(
    (flag, unflagged): (Option<&'static str>, bool),
    decision: &ColumnDecision,
) -> (Option<&'static str>, bool) {
    let unflagged = unflagged || (decision.problem.is_some() && decision.fix_flag.is_none());
    (flag.or(decision.fix_flag).filter(|_| !unflagged), unflagged)
}
