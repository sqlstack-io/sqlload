use crate::column_types::models::{ColumnType, Warehouse};
use crate::schema_plan::models::{DesiredColumn, LiveColumn, SchemaRules};

pub(crate) struct PlanSchemaTestCase {
    pub(crate) description: &'static str,
    pub(crate) desired: Vec<DesiredColumn>,
    pub(crate) live: Option<Vec<LiveColumn>>,
    pub(crate) rules: SchemaRules,
    /// `create`, `unchanged`, or one line per change.
    pub(crate) expected_action: &'static [&'static str],
    pub(crate) expected_written: &'static [&'static str],
    /// Text every blocking reason must include, joined; empty when not blocked.
    pub(crate) expected_blocked: &'static str,
    pub(crate) expected_fix_flag: Option<&'static str>,
    pub(crate) expected_warnings: usize,
}

/// A source `int32` and a pinned `int32` planned on one warehouse, into a new table and as columns added to an existing one.
pub(crate) struct WrittenIntegersTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: Warehouse,
    /// The types the two columns are written as, created then added.
    pub(crate) expected_types: [ColumnType; 4],
}

/// An `id` column planned against a live table, and the columns the plan lets load into a narrower live integer column, which SQLLoad checks at insert.
pub(crate) struct NarrowedTestCase {
    pub(crate) description: &'static str,
    pub(crate) desired: DesiredColumn,
    /// The live `id` column's type; `None` when the plan creates the table, as `--reload` does.
    pub(crate) live: Option<ColumnType>,
    pub(crate) rules: SchemaRules,
    /// `column:live type:widenable` for each checked column, `widenable` when `auto_widen` would widen it instead.
    pub(crate) expected_narrowed: &'static [&'static str],
    pub(crate) expected_written: &'static [&'static str],
}
