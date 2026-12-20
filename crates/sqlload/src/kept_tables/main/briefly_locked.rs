//! Schema changes to a table on a warehouse that keeps tables, waiting for its lock only briefly.

use crate::adapters::contract::constants::{BEGIN_STATEMENT, COMMIT_STATEMENT};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::postgres::constants::BLOCK_QUOTE;
use crate::kept_tables::constants::ALTER_LOCK_TIMEOUT;
use crate::loader::models::TablePlan;

/// `alters`, `table`'s schema changes, in a transaction of their own before the load, each waiting at most [`ALTER_LOCK_TIMEOUT`] for the table's lock on a warehouse that keeps tables (Postgres), whoever created the table, so a long reader fails the load rather than queueing every other session behind it, with an error naming the table, its owner and the roles of the sessions holding its lock; any other warehouse's as they are. A `replace` or `--reload` refills the table in a later transaction, so a refill that fails keeps the added columns and the old rows.
pub fn briefly_locked(table: &TablePlan, alters: Vec<String>) -> Vec<String> {
    if !sql_adapter(table.spec.warehouse).keeps_tables() {
        return alters;
    }
    let adapter = sql_adapter(table.spec.warehouse);
    let target = adapter
        .render_loader_value_literal(&adapter.render_qualified_name(&table.spec.destination));
    let mut statements = vec![
        BEGIN_STATEMENT.to_owned(),
        format!("SET LOCAL lock_timeout = '{ALTER_LOCK_TIMEOUT}'"),
    ];
    statements.extend(named_timeout(&target, alters));
    statements.push(COMMIT_STATEMENT.to_owned());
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
         'SQLLoad waited {ALTER_LOCK_TIMEOUT} for the lock on %s, owned by role %s, to change its columns, but %s hold a lock on it; load again once their queries finish, or have them ended', \
         shown, owner, coalesce('sessions of ' || holders, 'other sessions')); END {BLOCK_QUOTE}",
        alters.join("; ")
    )]
}
