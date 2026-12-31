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

/// The functions DuckDB has loaded, lower-cased; listing them loads nothing.
#[cfg(feature = "duckdb")]
pub(crate) const LOADED_FUNCTIONS: &str =
    "SELECT DISTINCT lower(function_name) FROM duckdb_functions()";

/// The tables and views in every attached database, lower-cased, which a name with a dot or slash may be rather than a file.
#[cfg(feature = "duckdb")]
pub(crate) const KNOWN_RELATIONS: &str = "SELECT lower(table_name) FROM duckdb_tables() \
     UNION SELECT lower(view_name) FROM duckdb_views()";

/// The kind `json_serialize_sql` gives a function call.
#[cfg(feature = "duckdb")]
pub(crate) const FUNCTION_CLASS: &str = "FUNCTION";

/// The kind `json_serialize_sql` gives a table or file named in `FROM`.
#[cfg(feature = "duckdb")]
pub(crate) const BASE_TABLE_NODE: &str = "BASE_TABLE";

/// What a URL holds after its scheme.
#[cfg(feature = "duckdb")]
pub(crate) const URL_SCHEME: &str = "://";

/// The URL scheme of a local file.
#[cfg(feature = "duckdb")]
pub(crate) const FILE_URL: &str = "file://";

/// File suffixes DuckDB reads without an extension.
#[cfg(feature = "duckdb")]
pub(crate) const DUCKDB_FILE_FORMATS: &[&str] = &[
    ".csv", ".tsv", ".txt", ".json", ".jsonl", ".ndjson", ".parquet",
];

/// Compression suffixes DuckDB reads such files through without an extension.
#[cfg(feature = "duckdb")]
pub(crate) const DUCKDB_COMPRESSIONS: &[&str] = &[".gz", ".zst"];
