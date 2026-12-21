pub(crate) struct RenderedTestCase {
    pub(crate) description: &'static str,
    pub(crate) rendered: Vec<String>,
    pub(crate) expected_statements: &'static [&'static str],
}

pub(crate) struct WriteApiBatchTestCase {
    pub(crate) description: &'static str,
    /// The rows go to a build table, which leaves out fields outside `columns`.
    pub(crate) builds: bool,
    pub(crate) columns: Vec<crate::schema_plan::models::DesiredColumn>,
    pub(crate) batch: arrow_array::RecordBatch,
    /// Each column as `name: type = value|value`, or the error up to its first `: `.
    pub(crate) expected_batch: Result<&'static str, &'static str>,
}

pub(crate) struct AppendRequestsTestCase {
    pub(crate) description: &'static str,
    /// Ids 0 to `rows - 1`, each with a note of `note_bytes` characters.
    pub(crate) rows: i64,
    pub(crate) note_bytes: usize,
    /// The first rows of the batch that are cut, as a slice sharing its buffers.
    pub(crate) sliced_rows: usize,
    pub(crate) max_bytes: usize,
    /// Every request at most `max_bytes` once encoded.
    pub(crate) expected_within_limit: bool,
    /// More than one request.
    pub(crate) expected_split: bool,
    /// The ids the requests decode back to, in order, as `first..=last` and their count.
    pub(crate) expected_ids: String,
}

pub(crate) struct PullQueryTestCase {
    pub(crate) description: &'static str,
    pub(crate) columns: Vec<crate::schema_plan::models::DesiredColumn>,
    pub(crate) groups: Vec<crate::adapters::bigquery::_helpers::dialect::pull::PulledGroup>,
    pub(crate) expected_query: &'static str,
    pub(crate) expected_definitions: &'static str,
}

pub(crate) struct PullQueriesTestCase {
    pub(crate) description: &'static str,
    pub(crate) groups: Vec<crate::adapters::bigquery::_helpers::dialect::pull::PulledGroup>,
    pub(crate) expected_queries: usize,
}

pub(crate) struct SelectedInsertTestCase {
    pub(crate) description: &'static str,
    pub(crate) columns: Vec<crate::schema_plan::models::DesiredColumn>,
    /// The rows go to a build table in their final types, rather than the staging table.
    pub(crate) builds: bool,
    /// A merge's `unique_key`.
    pub(crate) merge_key: Vec<&'static str>,
    pub(crate) expected_insert: &'static str,
}

pub(crate) struct PruneTestCase {
    pub(crate) description: &'static str,
    pub(crate) partition_by: &'static str,
    pub(crate) mode: crate::adapters::contract::models::WriteMode,
    /// Text the one statement must contain.
    pub(crate) expected_pieces: &'static [&'static str],
    /// It declares the staged partitions and keeps to them.
    pub(crate) expected_pruned: bool,
}

pub(crate) struct DriftTestCase {
    pub(crate) description: &'static str,
    /// `tables.get`'s answer for the live table.
    pub(crate) found: serde_json::Value,
    pub(crate) layout: crate::loader::models::TableLayout,
    pub(crate) expected_drift: Option<&'static str>,
}

pub(crate) struct LayoutProblemsTestCase {
    pub(crate) description: &'static str,
    pub(crate) layout: crate::loader::models::TableLayout,
    /// How each problem starts, in order.
    pub(crate) expected_problems: &'static [&'static str],
}

pub(crate) struct PartitionFilterTestCase {
    pub(crate) description: &'static str,
    pub(crate) strategy: crate::project::models::WriteStrategy,
    pub(crate) unique_key: &'static [&'static str],
    pub(crate) newest_by: &'static [&'static str],
    /// TOML under the table's entry.
    pub(crate) settings: &'static str,
    pub(crate) expected_problems: &'static [&'static str],
}

/// A statement sent to the fake BigQuery and its single text answer.
pub(crate) struct FakeProbeTestCase {
    pub(crate) description: &'static str,
    /// A probe the adapter renders, or one changed from it.
    pub(crate) statement: String,
    /// The answer's text; `None` when it must be refused for reading a table without its partition filter.
    pub(crate) expected_answer: Option<&'static str>,
}

/// A swap of `raw.orders` whose IAM policy holds `bindings`, run against a fake BigQuery through SQLLoad's own client.
pub(crate) struct RelayoutIamTestCase {
    pub(crate) description: &'static str,
    pub(crate) bindings: Option<serde_json::Value>,
    pub(crate) relayout: bool,
    /// The identity lacks `bigquery.tables.setIamPolicy`.
    pub(crate) denies_set: bool,
    pub(crate) expected_error: &'static str,
    pub(crate) expected_bindings: serde_json::Value,
    /// The rows `raw.orders` holds after: 2 when the build table's rows replaced its 1.
    pub(crate) expected_rows: usize,
    pub(crate) expected_calls: &'static [&'static str],
}

/// A statement, and the table it renames out of the way for a relayout.
pub(crate) struct RelayoutRenameTestCase {
    pub(crate) description: &'static str,
    pub(crate) statement: &'static str,
    pub(crate) expected_table: Option<[&'static str; 3]>,
}
