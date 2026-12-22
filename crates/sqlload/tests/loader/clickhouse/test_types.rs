//! The cases the ClickHouse loader tests run.

/// A Parquet events file a ClickHouse pull test writes.
pub(crate) struct EventsFile {
    pub(crate) key: &'static str,
    pub(crate) ids: std::ops::RangeInclusive<i64>,
    pub(crate) note: Option<&'static str>,
}

/// One load of the ClickHouse pull test: the files written before it, and what it must show.
pub(crate) struct FilesPullTestCase {
    pub(crate) description: &'static str,
    pub(crate) files: Vec<EventsFile>,
    /// Text the plan holds, or the error the load fails with.
    pub(crate) expected_plan: Result<&'static str, &'static str>,
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}

/// One load after a source change, which either runs or is refused at plan.
pub(crate) struct RefusedRunTestCase {
    pub(crate) description: &'static str,
    /// SQL run in Postgres before this load.
    pub(crate) source_change: &'static str,
    /// `--reload`, rebuilding the table.
    pub(crate) reload: bool,
    /// Empty when the load runs; otherwise text its refusal contains.
    pub(crate) expected_refusal: &'static str,
    /// A query on the destination and its expected single text result afterwards.
    pub(crate) check_query: &'static str,
    pub(crate) expected_result: &'static str,
}
