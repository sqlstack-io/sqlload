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
pub(crate) const VIEW_KIND: &str = "view";

/// Postgres's SQLSTATE for a cancelled statement, by a cancel request or `statement_timeout`.
pub(crate) const QUERY_CANCELED: &str = "57014";

/// Postgres's SQLSTATE for a write in a read-only transaction.
pub(crate) const READ_ONLY_SQL_TRANSACTION: &str = "25006";

/// The header Postgres adds to a `numeric(p, s)` type modifier; a smaller one means no precision.
pub(crate) const NUMERIC_TYPMOD_HEADER: i32 = 4;

/// The 11-bit scale in a `numeric` type modifier at and above which it is negative, in two's complement.
pub(crate) const NUMERIC_NEGATIVE_SCALE: i16 = 1024;

/// The statements a DuckDB query may start with: those that only read. DuckDB's read-only mode refuses writes to the database file but not `COPY … TO`, `ATTACH`, `INSTALL` or `SET`, which would write files or change the instance a load shares; `EXPLAIN` is left out as `EXPLAIN ANALYZE` runs its statement.
pub(crate) const DUCKDB_READING_STATEMENTS: &[&str] = &[
    "SELECT",
    "WITH",
    "FROM",
    "VALUES",
    "TABLE",
    "SHOW",
    "DESCRIBE",
    "SUMMARIZE",
    "PIVOT",
    "UNPIVOT",
];

/// The option a MotherDuck connection string signs in with, up to its value.
pub(crate) const MOTHERDUCK_TOKEN_OPTION: &str = "motherduck_token=";
