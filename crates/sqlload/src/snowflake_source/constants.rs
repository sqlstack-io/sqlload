/// The most digits of a `NUMBER(p,0)` loaded as a 64-bit integer.
pub const LONGEST_INT_DIGITS: u8 = 18;

/// Text columns at least this long (Snowflake's default `VARCHAR` length) load as unbounded text.
pub const LONGEST_VARCHAR: u32 = 16_777_216;

/// Midnight, which `TIME` values are counted from in microseconds.
pub const TIME_ZERO: &str = "'00:00:00'::TIME";

/// The type times and timestamps unload as: whole microseconds.
pub const UNLOAD_INTEGER: &str = "NUMBER(18,0)";

/// The type an `int` column unloads as: wide enough for every 64-bit integer, which SQLLoad checks as it reads.
pub const UNLOAD_BIGINT: &str = "NUMBER(19,0)";

/// The user stage folder unloads go to when the source sets no `stage`.
pub const USER_STAGE_FOLDER: &str = "@~/sqlload_unload/";

/// Unloaded files downloaded at once.
pub const PARALLEL_DOWNLOADS: usize = 8;

/// Unloaded files downloaded at once to a local folder, each written as it arrives rather than held for Arrow, so more go at once.
pub const PARALLEL_FILE_DOWNLOADS: usize = 16;

/// The name prefix of the local temporary folder an internal-stage unload is downloaded into, so one a killed run leaves behind is easy to find.
pub const DOWNLOAD_PREFIX: &str = "sqlload-unload-";

/// The session schema; tables are always named with their schema.
pub const SESSION_SCHEMA: &str = "PUBLIC";

/// The columns [`catalog_statement`](crate::snowflake_source::_helpers::catalog::catalog_statement) reads of every table and view column, with each table's size and comment.
pub const CATALOG_COLUMNS: &str = "c.table_schema, c.table_name, c.column_name, c.data_type, c.numeric_precision, c.numeric_scale, c.character_maximum_length, c.is_nullable, t.row_count, t.bytes, t.comment";

/// What [`show_statement`](crate::snowflake_source::_helpers::catalog::show_statement) lists: a database's tables, with each one's row count, size and comment, and its views; metadata only, so it needs no warehouse.
pub const SHOWN_OBJECTS: [&str; 2] = ["TABLES", "VIEWS"];

/// The schema Snowflake's catalog views live in, which is never a source table.
pub const CATALOG_SCHEMA: &str = "INFORMATION_SCHEMA";

/// The most rows a `SHOW` command returns (more is an error without `LIMIT`); a listing this long may be cut short. The `LIMIT` of each [`show_statement`](crate::snowflake_source::_helpers::catalog::show_statement).
pub const SHOW_ROWS_MAX: usize = 10_000;

/// Up to this many matching tables are described one by one, a few at a time; more read the catalog views once, which costs over a second whatever the count.
pub const DESCRIBED_TABLES_MAX: usize = 32;

/// `DESCRIBE` statements in flight at once, and separately query tables being described.
pub const PARALLEL_DESCRIBES: usize = 8;

/// `information_schema.columns.is_nullable` for a column that cannot be NULL.
pub const CATALOG_NOT_NULL: &str = "NO";

/// `DESCRIBE RESULT`'s `null?` for a column that cannot be NULL.
pub const DESCRIBED_NOT_NULL: &str = "N";

/// `SHOW STAGES`'s type of an internal stage with client-side encryption; other internal types start with it.
pub const INTERNAL_STAGE: &str = "INTERNAL";

/// The S3 statuses for temporary credentials that have expired.
pub const EXPIRED_CREDENTIALS: [u16; 2] = [400, 403];

/// Whether the session folds quoted identifiers to upper case, which makes a column whose name isn't upper case unreadable by its quoted name.
pub const FOLDS_QUOTED_STATEMENT: &str =
    "SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION";

/// How the reason [`folded_table`](crate::snowflake_source::_helpers::catalog::folded_table) gives a column a folding session can't read starts, so a pin can't hide it.
pub const FOLDED_COLUMN_REASON: &str = "the session sets QUOTED_IDENTIFIERS_IGNORE_CASE";
