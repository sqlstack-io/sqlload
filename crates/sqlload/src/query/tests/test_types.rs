use crate::query::errors::QueryError;

/// The connection string a MotherDuck database opens with, and the path messages show.
pub(crate) struct ConnectionStringTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: &'static str,
    /// The connection's own token.
    pub(crate) token: Option<&'static str>,
    /// What a `motherduck_token` variable holds.
    pub(crate) variable: Option<&'static str>,
    pub(crate) expected_connection: Result<(&'static str, &'static str), QueryError>,
}

/// An `md:` path opened where DuckDB cannot fetch its `motherduck` extension.
pub(crate) struct NativeOpenTestCase {
    pub(crate) description: &'static str,
    pub(crate) path: &'static str,
    pub(crate) shown: &'static str,
    pub(crate) expected_start: &'static str,
    /// Words the message names: DuckDB's own extension.
    pub(crate) expected_mentions: &'static [&'static str],
    /// Words the message must never hold: the token, and any Python bridge.
    pub(crate) expected_absent: &'static [&'static str],
}

/// The highest `$n` placeholder one SQL text uses, under each warehouse's quoting.
pub(crate) struct PlaceholderTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) expected: [(crate::query::_helpers::statement::params::Lexing, usize); 3],
}

/// The one statement a SQL text holds, or `None` when it holds more.
pub(crate) struct OneStatementTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) lexing: crate::query::_helpers::statement::params::Lexing,
    pub(crate) expected: Option<&'static str>,
}
