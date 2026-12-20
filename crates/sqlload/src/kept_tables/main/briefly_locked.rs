//! Schema changes to a table SQLLoad didn't create, waiting for its lock only briefly.

use crate::adapters::contract::constants::{BEGIN_STATEMENT, COMMIT_STATEMENT};
use crate::kept_tables::constants::ALTER_LOCK_TIMEOUT;

/// `alters`, the changes adding columns to a Postgres table SQLLoad didn't create, each waiting at most [`ALTER_LOCK_TIMEOUT`] for the table's lock, so a long reader of someone's table fails the load rather than queueing every other session behind it. Inside the commit that refills the table (`in_commit`, see [`alters_in_commit`](crate::kept_tables::main::alters_in_commit::alters_in_commit)) the timeout is set back after them; otherwise they run in a transaction of their own, which the timeout ends with.
pub fn briefly_locked(alters: Vec<String>, in_commit: bool) -> Vec<String> {
    let mut statements = vec![format!("SET LOCAL lock_timeout = '{ALTER_LOCK_TIMEOUT}'")];
    statements.extend(alters);
    match in_commit {
        true => statements.push("SET LOCAL lock_timeout TO DEFAULT".to_owned()),
        false => {
            statements.insert(0, BEGIN_STATEMENT.to_owned());
            statements.push(COMMIT_STATEMENT.to_owned());
        }
    }
    statements
}
