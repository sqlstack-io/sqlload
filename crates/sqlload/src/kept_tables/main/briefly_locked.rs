//! Schema changes to a table SQLLoad didn't create, waiting for its lock only briefly.

use crate::adapters::contract::constants::{BEGIN_STATEMENT, COMMIT_STATEMENT};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::postgres::constants::BLOCK_QUOTE;
use crate::kept_tables::constants::ALTER_LOCK_TIMEOUT;
use crate::kept_tables::main::alters_in_commit::alters_in_commit;
use crate::loader::models::TablePlan;
use crate::schema_plan::main::owned_table::owned_table;

/// `alters`, `table`'s schema changes, each waiting at most [`ALTER_LOCK_TIMEOUT`] for the table's lock when they add columns to a table SQLLoad didn't create on a warehouse that keeps tables (Postgres), so a long reader of someone's table fails the load rather than queueing every other session behind it, with an error naming the table, its owner and the roles of the sessions holding its lock; any other table's as they are. Inside the commit that refills the table (see [`alters_in_commit`]) the timeout is set back after them; otherwise they run in a transaction of their own, which the timeout ends with.
pub fn briefly_locked(table: &TablePlan, alters: Vec<String>) -> Vec<String> {
    let live = table.live.as_deref().unwrap_or_default();
    if !sql_adapter(table.spec.warehouse).keeps_tables() || owned_table(live, table.spec.compat) {
        return alters;
    }
    let adapter = sql_adapter(table.spec.warehouse);
    let target = adapter
        .render_loader_value_literal(&adapter.render_qualified_name(&table.spec.destination));
    let mut statements = vec![format!("SET LOCAL lock_timeout = '{ALTER_LOCK_TIMEOUT}'")];
    statements.extend(named_timeout(&target, alters));
    match alters_in_commit(table) {
        true => statements.push("SET LOCAL lock_timeout TO DEFAULT".to_owned()),
        false => {
            statements.insert(0, BEGIN_STATEMENT.to_owned());
            statements.push(COMMIT_STATEMENT.to_owned());
        }
    }
    statements
}

/// `alters` in one `DO` block that turns Postgres' bare "canceling statement due to lock timeout" into an error naming `target` (a text literal of its qualified name), its owner, and the roles and process ids of this database's sessions holding a lock on it or on one of its partitions or inheritance children, each with the table it locks, so the user knows whose query to wait for or end. A name holding the block's quote tag gets the bare alters, which time out with Postgres' own message.
fn named_timeout(target: &str, alters: Vec<String>) -> Vec<String> {
    if target.contains(BLOCK_QUOTE) || alters.iter().any(|alter| alter.contains(BLOCK_QUOTE)) {
        return alters;
    }
    vec![format!(
        "DO {BLOCK_QUOTE} DECLARE shown text; owner text; holders text; BEGIN {}; \
         EXCEPTION WHEN lock_not_available THEN \
         SELECT format('%I.%I', n.nspname, c.relname), format('%I', pg_get_userbyid(c.relowner)) INTO shown, owner \
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = {target}::regclass; \
         WITH RECURSIVE tree(oid) AS (SELECT {target}::regclass::oid UNION SELECT i.inhrelid FROM pg_inherits i JOIN tree ON i.inhparent = tree.oid) \
         SELECT string_agg(DISTINCT format('role %I (pid %s) on %I.%I', a.usename, a.pid, hn.nspname, hc.relname), ', ') INTO holders \
         FROM pg_locks l JOIN tree ON tree.oid = l.relation JOIN pg_stat_activity a ON a.pid = l.pid \
         JOIN pg_class hc ON hc.oid = l.relation JOIN pg_namespace hn ON hn.oid = hc.relnamespace \
         WHERE l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
         AND l.granted AND l.pid <> pg_backend_pid(); \
         RAISE EXCEPTION USING ERRCODE = 'lock_not_available', MESSAGE = format(\
         'SQLLoad waited {ALTER_LOCK_TIMEOUT} for the lock on %s, owned by role %s, to add columns, but %s hold a lock on it; load again once their queries finish, or have them ended', \
         shown, owner, coalesce('sessions of ' || holders, 'other sessions')); END {BLOCK_QUOTE}",
        alters.join("; ")
    )]
}
