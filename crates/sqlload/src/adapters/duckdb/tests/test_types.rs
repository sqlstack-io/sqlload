use crate::adapters::duckdb::_helpers::pull_sql::PulledFile;
use crate::column_types::models::ColumnType;
use crate::schema_plan::models::DesiredColumn;

pub(crate) struct PullInsertTestCase {
    pub(crate) description: &'static str,
    pub(crate) columns: Vec<DesiredColumn>,
    /// Each column the files hold, with its name in them.
    pub(crate) in_files: Vec<(String, String)>,
    pub(crate) files: Vec<PulledFile>,
    /// The target is MotherDuck, which reads the files on its servers.
    pub(crate) remote: bool,
    pub(crate) expected_sql: &'static str,
}

pub(crate) struct ReservedNameTestCase {
    pub(crate) description: &'static str,
    pub(crate) column: &'static str,
    pub(crate) expected_refused: bool,
}

pub(crate) struct AwsVariablesTestCase {
    pub(crate) description: &'static str,
    /// The environment's `AWS_*` variables.
    pub(crate) variables: &'static [(&'static str, &'static str)],
    /// Whether DuckDB leaves a connection without its own endpoint to SQLLoad's reader.
    pub(crate) expected_custom_endpoint: bool,
    pub(crate) expected_region: &'static str,
}

pub(crate) struct S3SecretTestCase {
    pub(crate) description: &'static str,
    pub(crate) bucket: &'static str,
    /// Key id, secret and session token, as SQLLoad's own S3 reads use them.
    pub(crate) keys: Option<[&'static str; 3]>,
    /// The secret's statement after `CREATE OR REPLACE TEMPORARY SECRET `.
    pub(crate) expected_sql: &'static str,
    pub(crate) expected_parameters: &'static [&'static str],
}

pub(crate) struct UnloadedInsertTestCase {
    pub(crate) description: &'static str,
    /// The timestamp, the timestamp with time zone and the time, as whole microseconds.
    pub(crate) micros: [i64; 3],
    /// The session's time zone, with ICU loaded; `None` leaves ICU unloaded.
    pub(crate) time_zone: Option<&'static str>,
    pub(crate) expected_values: [&'static str; 6],
}

pub(crate) struct PulledUnloadedTestCase {
    pub(crate) description: &'static str,
    /// The rows the unload reports.
    pub(crate) reported: u64,
    /// Whether the unload wrote its file.
    pub(crate) with_files: bool,
    pub(crate) expected_outcome: &'static str,
    pub(crate) expected_rows: u64,
}

pub(crate) struct MotherDuckPathTestCase {
    pub(crate) description: &'static str,
    pub(crate) database: &'static str,
    pub(crate) expected_path: Result<&'static str, &'static str>,
}

pub(crate) struct MotherDuckTokenTestCase {
    pub(crate) description: &'static str,
    pub(crate) token: Option<&'static str>,
    /// The environment variables set, by name.
    pub(crate) variables: &'static [(&'static str, &'static str)],
    pub(crate) expected_token: Option<&'static str>,
}

pub(crate) struct ConnectionStringTestCase {
    pub(crate) description: &'static str,
    pub(crate) path: &'static str,
    pub(crate) token: &'static str,
    pub(crate) expected_string: &'static str,
}

pub(crate) struct MotherDuckRefusalTestCase {
    pub(crate) description: &'static str,
    /// DuckDB's error opening the database.
    pub(crate) error: String,
    pub(crate) token: &'static str,
    pub(crate) expected_message: &'static str,
}

pub(crate) struct MotherDuckOpenTestCase {
    pub(crate) description: &'static str,
    pub(crate) connection_database: Option<&'static str>,
    pub(crate) target_database: Option<&'static str>,
    pub(crate) expected_error: &'static str,
}

pub(crate) struct ResolvedDatabaseTestCase {
    pub(crate) description: &'static str,
    /// The connection's `database` line, if any.
    pub(crate) connection_line: &'static str,
    /// The target's `database` line, if any.
    pub(crate) target_line: &'static str,
    /// The tables' database, or the project error.
    pub(crate) expected_database: Result<&'static str, &'static str>,
}

pub(crate) struct DuckDbPathTestCase {
    pub(crate) description: &'static str,
    pub(crate) path: &'static str,
    pub(crate) expected_error: Option<&'static str>,
}

pub(crate) struct MotherDuckRouteTestCase {
    pub(crate) description: &'static str,
    pub(crate) motherduck: bool,
    /// The stores whose Parquet files the destination reads itself.
    pub(crate) expected_pulls_from: Vec<crate::routing::models::Store>,
}

pub(crate) struct AttachedDatabaseTestCase {
    pub(crate) description: &'static str,
    /// Run before reading the schema, beside `raw.orders (id)` in the current database.
    pub(crate) setup: &'static str,
    pub(crate) expected_columns: &'static [&'static str],
    pub(crate) expected_dropped: usize,
    /// `orders`'s child-table listing (staging tables included), each name after its `1` (has a parent-id column) or `0` mark, sorted.
    pub(crate) expected_children: &'static [&'static str],
}

pub(crate) struct IndexReplayTestCase {
    pub(crate) description: &'static str,
    /// `CREATE INDEX` statements on `raw.orders`, run before a database named `raw` is attached.
    pub(crate) indexes: &'static str,
    /// The index names on the rebuilt table, comma-separated in order.
    pub(crate) expected_indexes: &'static str,
}

pub(crate) struct UnloadedSqlTestCase {
    pub(crate) description: &'static str,
    /// The table's constant columns: name, type and value as text.
    pub(crate) constants: &'static [(&'static str, ColumnType, &'static str)],
    pub(crate) expected_sql: &'static str,
}

pub(crate) struct MergeDedupeTestCase {
    pub(crate) description: &'static str,
    /// The `newest_by` columns, of `score` and `name`.
    pub(crate) newest_by: &'static [&'static str],
    /// Rows already in the table, as `(id, name, score)` SQL values.
    pub(crate) existing: &'static [&'static str],
    /// Staged rows, as `(id, name, score, _sqlload_row)` SQL values, in the order they are inserted.
    pub(crate) staged: &'static [&'static str],
    /// The table's rows after the merge, as `id:name`, sorted.
    pub(crate) expected_rows: &'static [&'static str],
}

pub(crate) struct SecretCurrentTestCase {
    pub(crate) description: &'static str,
    /// The secret set on the database for the bucket: its parameters, whether its keys come from the credential chain, and how many seconds ago it was set.
    pub(crate) set: Option<(&'static [&'static str], bool, u64)>,
    /// The secret a table would set now: its parameters, and whether its keys come from the credential chain.
    pub(crate) wanted: (&'static [&'static str], bool),
    pub(crate) expected_current: bool,
}

pub(crate) struct GcsAccessTestCase {
    pub(crate) description: &'static str,
    /// The connection's HMAC key ID and secret, if it has one.
    pub(crate) hmac: Option<(&'static str, &'static str)>,
    /// The secrets map key, the secret's statement and its parameters; `None` for no access.
    pub(crate) expected_access: Option<(&'static str, &'static str, &'static [&'static str])>,
}

#[cfg(not(windows))]
pub(crate) struct WrittenFileTestCase {
    pub(crate) description: &'static str,
    /// The second load's path, relative to the directory holding the first load's `shop.duckdb`.
    pub(crate) second: &'static str,
    /// Whether the first load is alone on its file while the second is open.
    pub(crate) expected_alone_beside: bool,
}

pub(crate) struct CancelledStatementTestCase {
    pub(crate) description: &'static str,
    /// The rows the statement sums a hash over: far too many to finish when cancelled.
    pub(crate) rows: u64,
    /// How long after its thread starts the statement the table's load is cancelled; never when `None`.
    pub(crate) cancel_after: Option<std::time::Duration>,
    /// The count, or whether its error is the interrupt a cancel sends.
    pub(crate) expected_outcome: Result<i64, bool>,
}

pub(crate) struct RecoveredAmongTestCase {
    pub(crate) description: &'static str,
    /// Tables in the destination's `raw` schema.
    pub(crate) relations: usize,
    /// Tables of it the load loads, the marked one among them.
    pub(crate) loaded: usize,
    /// The loads recovery removes.
    pub(crate) expected_removed: usize,
    /// The rows `raw.t0` keeps: the other load's.
    pub(crate) expected_kept: i64,
}

pub(crate) struct FileRowsTestCase {
    pub(crate) description: &'static str,
    /// The cursor column and its type; `None` for the whole table.
    pub(crate) cursor: Option<(&'static str, ColumnType)>,
    /// The range's `from` and `to` bounds on the cursor.
    pub(crate) bounds: (Option<&'static str>, Option<&'static str>),
    pub(crate) expected_lines: &'static [&'static str],
}
