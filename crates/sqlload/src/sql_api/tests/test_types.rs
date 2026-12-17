/// A result's columns and rows, as a test expects them.
pub(crate) type ExpectedRows = (
    &'static [&'static str],
    &'static [&'static [Option<&'static str>]],
);

/// One statement and a script run through a password sign-in's client against a fake Snowflake that answers only the driver protocol.
pub(crate) struct RunInDriverTestCase {
    pub(crate) description: &'static str,
    pub(crate) statement: &'static str,
    pub(crate) script: &'static [&'static str],
    /// The statement's columns and rows.
    pub(crate) expected_single: ExpectedRows,
    /// Each script statement's columns and rows.
    pub(crate) expected_script: &'static [ExpectedRows],
    /// The method and path of each request the fake saw.
    pub(crate) expected_paths: &'static [&'static str],
    /// The first query-request's `parameters`, as JSON text.
    pub(crate) expected_parameters: &'static str,
}
