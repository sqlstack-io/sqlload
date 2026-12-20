//! Schema changes to a table SQLLoad didn't create, waiting for its lock only briefly.

use crate::adapters::contract::constants::{BEGIN_STATEMENT, COMMIT_STATEMENT};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::kept_tables::constants::ALTER_LOCK_TIMEOUT;
use crate::kept_tables::main::alters_in_commit::alters_in_commit;
use crate::loader::models::TablePlan;
use crate::schema_plan::main::owned_table::owned_table;

/// `alters`, `table`'s schema changes, each waiting at most [`ALTER_LOCK_TIMEOUT`] for the table's lock when they add columns to a table SQLLoad didn't create on a warehouse that keeps tables (Postgres), so a long reader of someone's table fails the load rather than queueing every other session behind it; any other table's as they are. Inside the commit that refills the table (see [`alters_in_commit`]) the timeout is set back after them; otherwise they run in a transaction of their own, which the timeout ends with.
pub fn briefly_locked(table: &TablePlan, alters: Vec<String>) -> Vec<String> {
    let live = table.live.as_deref().unwrap_or_default();
    if !sql_adapter(table.spec.warehouse).keeps_tables() || owned_table(live, table.spec.compat) {
        return alters;
    }
    let mut statements = vec![format!("SET LOCAL lock_timeout = '{ALTER_LOCK_TIMEOUT}'")];
    statements.extend(alters);
    match alters_in_commit(table) {
        true => statements.push("SET LOCAL lock_timeout TO DEFAULT".to_owned()),
        false => {
            statements.insert(0, BEGIN_STATEMENT.to_owned());
            statements.push(COMMIT_STATEMENT.to_owned());
        }
    }
    statements
}
