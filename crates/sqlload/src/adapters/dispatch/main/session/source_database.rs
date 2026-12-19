//! The database a `session` source's names are qualified with.

use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::adapters::session::models::SessionDestination;

/// The `database` of `session`'s connection, quoted as a target on its warehouse quotes it (a plain Snowflake name upper-cased); `None` when it names none, which leaves names in the session's current database.
pub fn source_database(session: &SessionDestination) -> Option<String> {
    session
        .database
        .as_deref()
        .map(|database| sql_adapter(session.connection.warehouse).render_identifier(database))
}
