pub(crate) struct LayoutTestCase {
    pub(crate) description: &'static str,
    pub(crate) layout: crate::loader::models::TableLayout,
    pub(crate) unique_key: &'static [&'static str],
    pub(crate) expected_clauses: &'static str,
}

pub(crate) struct PartitionStatementsTestCase {
    pub(crate) description: &'static str,
    /// The condition on the table's rows the delta replaces; `None` for an append.
    pub(crate) displaced: Option<&'static str>,
    /// The partitions of the delta's rows.
    pub(crate) new: &'static [&'static str],
    /// The table's partitions holding rows the delta replaces.
    pub(crate) replaced: &'static [&'static str],
    /// Whether the server can pin a lightweight `DELETE` (ClickHouse 25.5 and later).
    pub(crate) lightweight: bool,
    pub(crate) expected_statements: &'static [&'static str],
}

pub(crate) struct ArrowBatchTestCase {
    pub(crate) description: &'static str,
    /// The rows go to a build table, which leaves out fields outside `columns`.
    pub(crate) builds: bool,
    pub(crate) columns: Vec<crate::schema_plan::models::DesiredColumn>,
    pub(crate) batch: arrow_array::RecordBatch,
    /// Each column as `name: type = value|value`, or the error up to its first `: `.
    pub(crate) expected_batch: Result<&'static str, &'static str>,
}

pub(crate) struct LayoutProblemsTestCase {
    pub(crate) description: &'static str,
    pub(crate) warehouse: crate::column_types::models::Warehouse,
    pub(crate) layout: crate::loader::models::TableLayout,
    /// Text the single problem holds; `None` when the layout is taken.
    pub(crate) expected_problem: Option<&'static str>,
}

pub(crate) struct PublishStepTestCase {
    pub(crate) description: &'static str,
    pub(crate) statement: &'static str,
    /// The step it names, `None` for plain SQL, or an error.
    pub(crate) expected_step: Result<Option<crate::adapters::clickhouse::models::PublishStep>, ()>,
}

pub(crate) struct PullInsertTestCase {
    pub(crate) description: &'static str,
    pub(crate) columns: Vec<crate::schema_plan::models::DesiredColumn>,
    /// Whether the read is signed (with a session token), or unsigned for a public bucket.
    pub(crate) signed: bool,
    /// The query parameters sent beside the statement.
    pub(crate) expected_parameters: &'static [(&'static str, &'static str)],
    pub(crate) expected_insert: &'static str,
}

pub(crate) struct ObjectUrlTestCase {
    pub(crate) description: &'static str,
    pub(crate) bucket: &'static str,
    pub(crate) region: Option<&'static str>,
    pub(crate) endpoint: Option<&'static str>,
    /// Whether requests to the endpoint are virtual-hosted, the bucket already in it.
    pub(crate) in_endpoint: bool,
    pub(crate) key: &'static str,
    pub(crate) expected_url: &'static str,
}

pub(crate) struct TextRowsTestCase {
    pub(crate) description: &'static str,
    /// A `JSONCompactStrings` answer.
    pub(crate) answer: &'static str,
    pub(crate) expected_rows: &'static [&'static [Option<&'static str>]],
}

pub(crate) struct SortedInsertTestCase {
    pub(crate) description: &'static str,
    /// The partition key `system.tables` reports, empty for an unpartitioned table.
    pub(crate) key: &'static str,
    pub(crate) key_columns: &'static [&'static str],
    pub(crate) expected_insert: &'static str,
}

pub(crate) struct UnloadedInsertTestCase {
    pub(crate) description: &'static str,
    pub(crate) columns: Vec<crate::schema_plan::models::DesiredColumn>,
    /// Whether the read is signed, or unsigned for a public bucket.
    pub(crate) signed: bool,
    pub(crate) expected_insert: &'static str,
}

pub(crate) struct ExceptionCodeTestCase {
    pub(crate) description: &'static str,
    /// A failure's text, as a ClickHouse client reports it.
    pub(crate) message: &'static str,
    pub(crate) expected_code: Option<&'static str>,
}

pub(crate) struct ConnectionRequestTestCase {
    pub(crate) description: &'static str,
    /// A project's `[connections.ch]`, whose `PORT` becomes a local server's port.
    pub(crate) connection: &'static str,
    /// The request's query parameters before SQLLoad's own settings, as `name=value` joined with `&`, or text the problem contains.
    pub(crate) expected_outcome: &'static str,
}

/// A `--reload` changing column types in a table's `SHOW CREATE TABLE`.
pub(crate) struct RetypedDefinitionTestCase {
    pub(crate) description: &'static str,
    /// Each retyped column as ClickHouse quotes it, and its new type.
    pub(crate) retyped: &'static [(&'static str, &'static str)],
    pub(crate) expected_definition: &'static str,
    /// The retyped columns no line of the definition defines, left for `MODIFY COLUMN`.
    pub(crate) expected_unmatched: &'static [&'static str],
}

/// A `--reload` of a ClickHouse table whose key column `id` is `int`, pinned to a new type.
pub(crate) struct ReloadKeyTestCase {
    pub(crate) description: &'static str,
    pub(crate) pinned: crate::column_types::models::ColumnType,
    /// Text of the refusal, or `None` when the table can be rebuilt.
    pub(crate) expected_problem: Option<&'static str>,
}

/// A full `replace` leaving `removed` columns out of a table whose objects are `rows`, as the objects query returns them, under the sink's `layout`.
pub(crate) struct RemovalsTestCase {
    pub(crate) description: &'static str,
    pub(crate) rows: &'static [[&'static str; 8]],
    pub(crate) removed: &'static [&'static str],
    pub(crate) layout: crate::loader::models::TableLayout,
    /// Each planned change's line, or the problems joined with `; `.
    pub(crate) expected: Result<&'static [&'static str], &'static str>,
    /// The statements the changes run on the build table `b`.
    pub(crate) expected_statements: &'static [&'static str],
}

/// A build table's keys given to a table's `SHOW CREATE TABLE`.
pub(crate) struct RekeyedDefinitionTestCase {
    pub(crate) description: &'static str,
    /// Each new key and its expression.
    pub(crate) rekeys: &'static [(crate::schema_plan::models::TableKey, &'static str)],
    /// The definition's key lines after.
    pub(crate) expected_keys: &'static str,
}
