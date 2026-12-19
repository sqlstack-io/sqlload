//! A commit's statements with the schema changes that run inside it.

use crate::adapters::contract::constants::BEGIN_STATEMENT;

/// `statements`, a commit, with `alters`, the schema changes that run inside it (see [`alters_in_commit`](crate::kept_tables::main::alters_in_commit::alters_in_commit)), after its `BEGIN`.
pub fn with_commit_alters(alters: Option<Vec<String>>, mut statements: Vec<String>) -> Vec<String> {
    let Some(alters) = alters else {
        return statements;
    };
    let at = (statements.iter())
        .position(|statement| statement == BEGIN_STATEMENT)
        .map_or(0, |begin| begin + 1);
    statements.splice(at..at, alters);
    statements
}
