use arrow_array::ArrayRef;

use crate::column_types::models::ColumnType;
use crate::row_batches::models::NonFinite;

pub(crate) struct SourceColumnTestCase {
    pub(crate) description: &'static str,
    /// The schema field as BigQuery's REST API gives it, as JSON text.
    pub(crate) field: &'static str,
    /// The portable type; `None` when a type must be pinned.
    pub(crate) expected_type: Option<ColumnType>,
    pub(crate) expected_shown: &'static str,
    pub(crate) expected_nullable: bool,
}

pub(crate) struct ConvertBatchTestCase {
    pub(crate) description: &'static str,
    /// The column as the Storage Read API sends it.
    pub(crate) read: fn() -> ArrayRef,
    pub(crate) output: ColumnType,
    /// What a NaN or infinite float inside a JSON value becomes.
    pub(crate) nonfinite: NonFinite,
    /// The converted value as text; `None` when the conversion fails.
    pub(crate) expected_value: Option<&'static str>,
}

pub(crate) struct ReadColumnsTestCase {
    pub(crate) description: &'static str,
    pub(crate) pinned: Vec<(&'static str, ColumnType)>,
    /// Each read column's expression and type, or the problems.
    pub(crate) expected_columns: Result<Vec<(&'static str, ColumnType)>, Vec<&'static str>>,
}

pub(crate) struct SelectQueryTestCase {
    pub(crate) description: &'static str,
    /// The query table's `sql`; `None` reads the table itself.
    pub(crate) sql: Option<&'static str>,
    /// The instant, in milliseconds, a table is read as of.
    pub(crate) as_of: Option<i64>,
    pub(crate) expected_query: &'static str,
}

pub(crate) struct CountQueryTestCase {
    pub(crate) description: &'static str,
    /// The table's query; `None` counts the table itself.
    pub(crate) sql: Option<&'static str>,
    pub(crate) filter: &'static str,
    pub(crate) expected_query: &'static str,
}

pub(crate) struct SelectProblemTestCase {
    pub(crate) description: &'static str,
    /// The table's columns, as `tables.get` describes them.
    pub(crate) fields: Vec<serde_json::Value>,
    pub(crate) pinned: Vec<(&'static str, ColumnType)>,
    /// The table's location, as `tables.get` gives it.
    pub(crate) location: &'static str,
    /// Where query jobs on its connection run; `None` when BigQuery picks each job's location.
    pub(crate) job_location: Option<&'static str>,
    /// Why BigQuery can't select the rows into a BigQuery table itself, if it can't.
    pub(crate) expected_problem: Option<&'static str>,
}

pub(crate) struct SessionSelectTestCase {
    pub(crate) description: &'static str,
    /// The column `v` as `tables.get` describes it.
    pub(crate) field: serde_json::Value,
    /// The type `v` is pinned to, if any.
    pub(crate) pinned: Option<crate::column_types::models::ColumnType>,
    /// The query a caller's BigQuery session reads `v` with.
    pub(crate) expected_query: &'static str,
}
