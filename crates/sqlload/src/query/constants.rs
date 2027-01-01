//! The Arrow field metadata a query's columns carry, and how rows are batched.

/// Field metadata naming the column's type as the warehouse spells it, on every column read as text and on every column whose Arrow type stands for a wider family (such as `Decimal256(39, 0)` for `HUGEINT`).
pub const SOURCE_TYPE_KEY: &str = "sqlload.source_type";

/// Field metadata set to `"true"` on a column whose type has no exact Arrow type, so its values come back as the warehouse's own exact text.
pub const AS_TEXT_KEY: &str = "sqlload.as_text";

/// Arrow's extension-type key, which marks JSON and UUID columns.
pub const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// Rows per record batch.
pub const BATCH_ROWS: usize = 8192;

/// Batches a query may have read ahead of its consumer.
pub(crate) const BATCHES_AHEAD: usize = 2;

/// The kind the DuckDB catalog query names a view by.
#[cfg(feature = "duckdb")]
pub(crate) const VIEW_KIND: &str = "view";

/// Postgres's SQLSTATE for a cancelled statement, by a cancel request or `statement_timeout`.
pub(crate) const QUERY_CANCELED: &str = "57014";

/// Postgres's SQLSTATE for a write in a read-only transaction.
pub(crate) const READ_ONLY_SQL_TRANSACTION: &str = "25006";

/// The header Postgres adds to a `numeric(p, s)` type modifier; a smaller one means no precision.
pub(crate) const NUMERIC_TYPMOD_HEADER: i32 = 4;

/// The 11-bit scale in a `numeric` type modifier at and above which it is negative, in two's complement.
pub(crate) const NUMERIC_NEGATIVE_SCALE: i16 = 1024;

/// The option a MotherDuck connection string signs in with, up to its value.
#[cfg(feature = "duckdb")]
pub(crate) const MOTHERDUCK_TOKEN_OPTION: &str = "motherduck_token=";

/// The alias DuckDB gives its JSON type.
#[cfg(feature = "duckdb")]
pub(crate) const JSON_ALIAS: &str = "JSON";

/// Table functions a DuckDB query may call by name: generators and readers. Others, such as `enable_logging`, `enable_profiling` and `checkpoint`, write files or change the shared instance even on a read-only database.
#[cfg(feature = "duckdb")]
pub(crate) const DUCKDB_READING_FUNCTIONS: &[&str] = &[
    "range",
    "generate_series",
    "unnest",
    "glob",
    "json_each",
    "json_tree",
    "sniff_csv",
    "repeat",
    "repeat_row",
];

/// Prefixes of the table functions that read files, the catalog or settings, such as `read_parquet`, `duckdb_tables` and `pragma_table_info`.
#[cfg(feature = "duckdb")]
pub(crate) const DUCKDB_READING_PREFIXES: &[&str] = &["read_", "duckdb_", "pragma_", "parquet_"];

/// The suffix of the table functions that scan a file or table format, such as `parquet_scan` and `iceberg_scan`.
#[cfg(feature = "duckdb")]
pub(crate) const DUCKDB_SCAN_SUFFIX: &str = "_scan";

/// The kind `json_serialize_sql` gives a table function reference.
#[cfg(feature = "duckdb")]
pub(crate) const TABLE_FUNCTION_NODE: &str = "TABLE_FUNCTION";

/// The `error_type` `json_serialize_sql` gives a syntax error.
#[cfg(feature = "duckdb")]
pub(crate) const PARSER_ERROR: &str = "parser";

/// The integer digits a BigQuery `NUMERIC` holds; a decimal parameter with more binds as `BIGNUMERIC`.
pub(crate) const NUMERIC_INTEGER_DIGITS: usize = 29;

/// The fraction digits a BigQuery `NUMERIC` holds; a decimal parameter with more binds as `BIGNUMERIC`.
pub(crate) const NUMERIC_FRACTION_DIGITS: usize = 9;

/// The statement type a BigQuery dry run gives a query that only reads.
pub(crate) const BIGQUERY_SELECT: &str = "SELECT";

/// How long one BigQuery poll waits on the server for the job to finish, in milliseconds, before the query checks its deadline and cancel again.
pub(crate) const BIGQUERY_POLL_WAIT_MS: u64 = 10_000;

/// The fraction digits of a second a BigQuery `INTERVAL`'s text can hold: nanoseconds.
pub(crate) const FRACTION_DIGITS: usize = 9;

/// The statement a Databricks query connection opens with, which proves its sign-in and gives its TIMESTAMP columns their zone.
pub(crate) const DATABRICKS_CURRENT_TIMEZONE: &str = "SELECT current_timezone()";

/// The prefix that asks Databricks for a query's columns instead of its rows.
pub(crate) const DESCRIBE_QUERY: &str = "DESCRIBE QUERY ";

/// The first keywords of the statements a Databricks query may run: the ones that only read.
pub(crate) const DATABRICKS_READING_KEYWORDS: &[&str] =
    &["SELECT", "WITH", "VALUES", "TABLE", "FROM"];

/// A Databricks `DECIMAL`'s precision and scale when its type names none.
pub(crate) const DATABRICKS_DECIMAL_DEFAULT: (u32, u32) = (10, 0);

/// The widest Databricks `DECIMAL`.
pub(crate) const DATABRICKS_MAX_DECIMAL_PRECISION: u8 = 38;

/// The shortest and longest `wait_timeout` Databricks takes, in seconds, besides 0.
pub(crate) const DATABRICKS_MIN_WAIT_SECS: u64 = 5;
pub(crate) const DATABRICKS_MAX_WAIT_SECS: u64 = 50;

/// How long a Databricks query waits between polls of a statement still running.
pub(crate) const DATABRICKS_POLL_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(250);

/// Result files a Databricks query downloads ahead of the one it is reading.
pub(crate) const DATABRICKS_DOWNLOADS_AHEAD: usize = 2;

/// Tries at downloading one Databricks result file, each after the first through a fresh link.
pub(crate) const DATABRICKS_DOWNLOAD_ATTEMPTS: usize = 3;

/// How long a stopped query waits for the warehouse to take its cancel before it returns the stop's error anyway.
pub(crate) const CANCEL_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// The `on_wait_timeout` that has Databricks cancel a statement still running when its wait ends, and the state it then ends in.
pub(crate) const DATABRICKS_CANCEL_ON_WAIT: &str = "CANCEL";
pub(crate) const DATABRICKS_CANCELED: &str = "CANCELED";
