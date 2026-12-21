/// Why a table a cancelled load stopped, or never started, failed.
pub const LOAD_CANCELLED: &str = "the load was cancelled";
/// What DuckDB and MotherDuck (`INTERRUPT Error`) and Postgres (`canceling statement due to user request`) report for a statement a cancel interrupted.
pub(crate) const INTERRUPTED_STATEMENT: [&str; 2] =
    ["INTERRUPT Error", "canceling statement due to user request"];
