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
