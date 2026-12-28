use std::time::Duration;

use crate::column_types::models::ColumnType;
use crate::file_store::models::OpenFolder;
use crate::files_source::models::{BatchFooters, DataFile, FilesRead};
use crate::load_naming::models::Compat;
use crate::loader::models::TableSpec;
use crate::postgres_source::models::ReadColumn;
use crate::schema_plan::models::{DesiredColumn, LiveColumn};
use crate::snowflake_source::models::UnloadedFiles;

/// A destination table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableName {
    pub database: Option<String>,
    pub schema: String,
    pub table: String,
}

/// How staged rows are written into the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteMode {
    Append,
    /// Upsert: rows whose key matches a staged row are replaced; with `dedupe`, of the staged rows sharing a key only the one it ranks first is merged. Keys match NULL-safely (a NULL matches a NULL), except the `not_null_keys` columns, whose staged values are never NULL, which compare with `=`.
    Merge {
        unique_key: Vec<String>,
        dedupe: Option<MergeDedupe>,
        /// The key columns whose staged values are never NULL: the source declares them NOT NULL, or `null_keys = "fail"` refuses a commit holding a NULL in them.
        not_null_keys: Vec<String>,
    },
    /// Rows with `from <= cursor_column < to` (open-ended when `None`) are replaced by the staged rows; with `values`, the rows whose cursor is one of them (a files source's partitions) instead. With a `replace_key`, the rows holding a key value a staged row holds are replaced too (alone, without a cursor), matched as a merge matches keys: NULL-safely, except the `not_null_keys` columns, which compare with `=`.
    DeleteInsert {
        cursor_column: Option<String>,
        from: Option<String>,
        to: Option<String>,
        values: Vec<String>,
        /// The rows whose cursor is NULL are replaced too, beside the range (alone when it has no bounds): the staged rows hold such rows again.
        null_cursors: bool,
        replace_key: Vec<String>,
        /// The `replace_key` columns whose staged values are never NULL: the source declares them NOT NULL, or `null_keys = "fail"` refuses a commit holding a NULL in them.
        not_null_keys: Vec<String>,
    },
    /// The staged rows become the whole table, atomically.
    Replace,
    /// The table is rebuilt from the staged rows with the current columns and types (`--reload`), in one statement.
    Recreate,
    /// Captured changes (`kind = "postgres_cdc"`), applied only where their `_sqlload_lsn` is newer than what the table holds, so a replayed batch changes nothing.
    Changes(ChangeWrite),
    /// The staged rows are every key the source holds (`load --sync-deletes`): the table's rows loaded before `before` whose key none of them holds are marked deleted, matched as a merge matches keys.
    MarkMissing(MarkWrite),
}

/// How a table's tombstones (`deletes_from`) mark its rows: those whose key a tombstone holds, deleted at or after the row's cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstoneWrite {
    /// The loaded tombstone table, holding the table's `unique_key` columns under the same names.
    pub tombstones: TableName,
    /// The tombstone table's column holding when each key was deleted.
    pub deleted_at: String,
    /// The table's `cursor_column`, every column of a coalesced one in order, whose first non-NULL value a tombstone's time must not be before.
    pub cursor: Vec<String>,
    pub unique_key: Vec<String>,
    /// The key columns whose values are never NULL, which compare with `=`; the rest match NULL-safely.
    pub not_null_keys: Vec<String>,
    /// `_sqlload_deleted_at` is set, on a row it is NULL on, to the latest time of the tombstones marking it, the same each time the row is marked again; otherwise the row is removed.
    pub soft: bool,
}

/// How a key scan marks the table's rows whose key the source no longer holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkWrite {
    pub unique_key: Vec<String>,
    /// The key columns whose staged values are never NULL, which compare with `=`; the rest match NULL-safely.
    pub not_null_keys: Vec<String>,
    /// `_sqlload_deleted_at` is set to `before` on a row it is NULL on; otherwise the row is removed.
    pub soft: bool,
    /// When the key read started, RFC 3339 UTC: a row loaded since (its `_sqlload_loaded_at` not before it) may hold a key the read missed, so it stays.
    pub before: String,
    /// The most percent of the table's rows (those not marked yet) one scan may mark; more fails the table, marking none.
    pub max_drop: u8,
}

impl WriteMode {
    /// The key columns a commit by this mode matches its staged rows on, and the setting naming them: a merge's `unique_key`, a `delete_insert`'s `replace_key`; `None` for the other modes.
    pub fn staged_key(&self) -> Option<(&[String], &'static str)> {
        match self {
            WriteMode::Merge { unique_key, .. } => Some((unique_key, "unique_key")),
            WriteMode::DeleteInsert { replace_key, .. } if !replace_key.is_empty() => {
                Some((replace_key, "replace_key"))
            }
            _ => None,
        }
    }

    /// The key columns a merge, a change apply, a key scan or a `delete_insert` by `replace_key` matches rows on, each with whether its staged values may be NULL, so it matches NULL-safely; none for the other modes.
    pub fn matched_keys(&self) -> Vec<(&str, bool)> {
        let (unique_key, not_null_keys) = match self {
            WriteMode::Merge {
                unique_key,
                not_null_keys,
                ..
            } => (unique_key, not_null_keys),
            WriteMode::Changes(change) => (&change.unique_key, &change.not_null_keys),
            WriteMode::MarkMissing(mark) => (&mark.unique_key, &mark.not_null_keys),
            WriteMode::DeleteInsert {
                replace_key,
                not_null_keys,
                ..
            } => (replace_key, not_null_keys),
            _ => return Vec::new(),
        };
        unique_key
            .iter()
            .map(|key| (key.as_str(), !not_null_keys.contains(key)))
            .collect()
    }
}

/// Which of a commit's staged rows sharing a merge key is kept: the newest by `newest_by` (the first column decides, the next breaks ties; a NULL loses to any value, two NULLs tie), then the one with the largest `ordinal`, the last in source order; and, with `newest_by`, none older than the table's row of its key, which it would overwrite. A NULL in the key is a value like any other, so rows sharing one are kept to one too, as the merge matches them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeDedupe {
    /// The staged column numbering rows in source order.
    pub ordinal: String,
    /// The columns whose higher values are newer, compared in order; empty, the last row read wins and every row overwrites.
    pub newest_by: Vec<String>,
}

/// How a batch of captured changes is applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeWrite {
    pub apply: ChangeApply,
    /// The source's key columns, which `merge` matches rows on.
    pub unique_key: Vec<String>,
    /// The key columns the source declares NOT NULL, which compare with `=`; the rest match NULL-safely.
    pub not_null_keys: Vec<String>,
    /// The newest truncate in the batch, applied before its rows (`merge` only; a changelog keeps it as a row).
    pub truncated: Option<Truncation>,
}

/// What a captured change does to the table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeApply {
    /// One row per key; a delete sets `_sqlload_deleted_at`.
    SoftDeletes,
    /// One row per key; a delete removes the row.
    HardDeletes,
    /// Every change appended as a row.
    Changelog,
}

/// A source `TRUNCATE`: its transaction's commit LSN and time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Truncation {
    pub lsn: i64,
    /// RFC 3339 UTC.
    pub committed_at: String,
}

/// Everything the statements of one write need.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteStatementsRequest<'a> {
    pub table: &'a TableName,
    /// The columns each row carries, `_sqlload_*` metadata included.
    pub columns: &'a [DesiredColumn],
    pub mode: &'a WriteMode,
    /// Columns staged in plain text that the write hashes in SQL (`hash` masking on the direct route): the lowercase hex SHA-256 of their text.
    pub hashed: &'a [String],
    /// The batches went straight into `staging`, built in the table's shape: the write only swaps it in, so no row is written twice, then re-creates these indexes.
    pub built: Option<&'a [String]>,
    /// The load id column and this load's id, whose rows a `delete_insert`'s deletes keep: the load committed some in pieces before. With a file column (a files source under `on_overlapping_files = "last_wins"`), a `replace_key` delete keeps only those of the same file as the staged rows of their value, so a later file replaces an earlier one's rows its earlier pieces committed.
    pub spared_load: Option<(&'a str, &'a str, Option<&'a str>)>,
    /// The columns, by their names in the table, the staged rows' files carried, which a merge's matched rows take: a files source's file that lacks a column the table has from other files keeps the table's value of it. `None`: every column.
    pub carried: Option<&'a [String]>,
    /// The table a merge rebuilding it beside itself into `table` replaces, whose rows `newest_by` compares with too, as the rows it leaves are copied in only before the swap; `None` otherwise.
    pub replaces: Option<&'a TableName>,
    /// The table's layout as its config says: a BigQuery write prunes by its partitioning and swaps a build table in with its `require_partition_filter`.
    pub layout: &'a crate::loader::models::TableLayout,
}

impl WriteStatementsRequest<'_> {
    /// The columns a merge's matched rows take from the staged rows: every column but the key's, of those the staged rows' files [carried](Self::carried).
    pub fn updated_columns<'b>(&'b self, unique_key: &'b [String]) -> Vec<&'b DesiredColumn> {
        self.columns
            .iter()
            .filter(|column| !unique_key.contains(&column.name))
            .filter(|column| {
                self.carried
                    .is_none_or(|carried| carried.contains(&column.name))
            })
            .collect()
    }
}

/// What a table rebuilt beside itself must keep, where the warehouse cannot copy it (DuckDB).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableShape {
    /// The `(...)` of its `CREATE TABLE`: columns and constraints.
    pub definition: String,
    /// The statements creating its indexes.
    pub indexes: Vec<String>,
    /// The `COMMENT ON` statements setting its comment and its columns' comments again.
    pub comments: Vec<String>,
}

/// A cursor position to read from the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorQuery<'a> {
    pub table: &'a TableName,
    pub column: &'a str,
    /// The further columns of a coalesced cursor: the maximum is then of the first non-NULL of `column` and these, as the source filter reads it.
    pub coalesce: &'a [String],
    pub column_type: &'a ColumnType,
    pub lookback: Option<Duration>,
    /// The table's `constant_columns` (name, type and value as text): only the rows holding these values count, so tables sharing a destination each read from their own maximum.
    pub scope: &'a [(String, ColumnType, String)],
    /// The table's layout, for the [filter](crate::adapters::contract::types::SqlAdapter::render_whole_table_filter) a query over every row needs.
    pub layout: &'a crate::loader::models::TableLayout,
}

/// Which way a cursor bound counted from now moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NowShift {
    /// Back by `lookback`, for the window's start.
    Back(Duration),
    /// Ahead by `lookahead`, for the window's end.
    Ahead(Duration),
}

/// How a cursor query's single value is turned into the lower bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorValue {
    /// Microseconds since the Unix epoch; `zoned` instants print with `+00`, wall-clock times without.
    EpochMicros { zoned: bool },
    /// An ISO `YYYY-MM-DD` date.
    Date,
    /// Used as it is (integers, decimals, text).
    Plain,
}

/// A cursor bound passed to a `?` placeholder rather than written into the filter, typed as its cursor column compares it, so the database's literal rules can't change it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundParameter {
    /// A text cursor's bound.
    Text(String),
    /// A wall-clock timestamp cursor's bound, and the fractional digits it is written with: its column's, as the source describes them, when it has no more, else `None` for every digit it has.
    Timestamp(chrono::NaiveDateTime, Option<u16>),
    /// A date cursor's bound.
    Date(chrono::NaiveDate),
}

/// A query for a cursor's maximum and how to read its result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorRead {
    pub sql: String,
    pub value: CursorValue,
}

/// Where one table's batches go, as the load planned them.
#[derive(Debug, Clone, Copy)]
pub struct WriteTarget<'a> {
    /// The table itself.
    pub table: &'a TableName,
    /// The staging or build table the batches land in, when they do not go straight into the table.
    pub staging: Option<&'a TableName>,
    /// The columns staged batches carry, the `_sqlload_*` metadata included.
    pub columns: &'a [DesiredColumn],
    /// The table's own columns in their final types, which a build table has.
    pub write_columns: &'a [DesiredColumn],
    /// How the table names the columns a load adds.
    pub compat: Compat,
    pub load_id: &'a str,
    /// The batch being filled, from 1.
    pub batch: u64,
    /// Batches go straight into the table, each committing.
    pub direct: bool,
    /// The batches land in a build table in their final types.
    pub builds: bool,
    /// The table's `constant_columns`: name, type and value as text, for a destination that loads the rows without SQLLoad seeing them.
    pub constants: &'a [(String, ColumnType, String)],
}

/// What a direct batch's load did (the destination reading the files itself), with the rows it loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectLoaded {
    /// Committed with the load.
    Committed(u64),
    /// In the staging table, waiting for the commit.
    Staged(u64),
}

/// One files batch the destination may load straight from the source's own files.
#[derive(Debug, Clone, Copy)]
pub struct DirectBatch<'a> {
    pub spec: &'a TableSpec,
    /// The files table's planned read.
    pub read: &'a FilesRead,
    /// The table's columns as the load writes them.
    pub write_columns: &'a [DesiredColumn],
    pub target: WriteTarget<'a>,
    /// The load time as an ISO 8601 UTC timestamp, written to every row.
    pub loaded_at: &'a str,
    pub files: &'a [DataFile],
    pub footers: &'a BatchFooters,
    /// The write mode of the batch's commit.
    pub mode: &'a WriteMode,
    /// The live table's columns as plan read them.
    pub live: Option<&'a [LiveColumn]>,
    /// The columns whose values SQLLoad checks against their narrower live columns ([`SchemaPlan::narrowed`](crate::schema_plan::models::SchemaPlan::narrowed)), which the destination can't read itself.
    pub narrowed: &'a [(String, LiveColumn, bool)],
    /// The files' own folder, which `copy_to_internal_stage` uploads them from.
    pub source_folder: Option<&'a OpenFolder>,
}

/// A warehouse source's rows the destination loads itself, without SQLLoad seeing them: times and timestamps held as whole microseconds, every other column as the type it is read as.
#[derive(Debug, Clone, Copy)]
pub struct UnloadedBatch<'a> {
    pub source: UnloadedSource<'a>,
    /// A merge's `unique_key`; empty for any other write mode.
    pub merge_key: &'a [String],
    /// The columns the rows hold, as they are read.
    pub read: &'a [ReadColumn],
    /// The table's columns as the load writes them.
    pub write_columns: &'a [DesiredColumn],
    pub target: WriteTarget<'a>,
    /// The load time as an ISO 8601 UTC timestamp, written to every row.
    pub loaded_at: &'a str,
}

/// Where the destination reads an unloaded batch's rows.
#[derive(Debug, Clone, Copy)]
pub enum UnloadedSource<'a> {
    /// One unload's files, which it reads itself.
    Files(&'a UnloadedFiles),
    /// The unload's query, which it runs itself in the source's own session.
    Query(&'a str),
}

/// A query a check before publish runs on a relation; each returns its values as text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckQuery<'a> {
    /// One text value: how many rows the relation holds, then how many of them have no value in each of these columns, separated by commas (one scan).
    Counts(&'a [String]),
    /// How many values of these columns more than one row holds, skipping rows with a NULL in them.
    Duplicates(&'a [String]),
    /// Up to five of those values, in order, each as its columns' text joined by `, `.
    DuplicateExamples(&'a [String]),
    /// How many values of these columns more than one row holds, a NULL equal to a NULL, as a merge matches keys.
    KeyDuplicates(&'a [String]),
    /// Up to five of those values, in order, each as its columns' text (`NULL` for a NULL) joined by `, `.
    KeyDuplicateExamples(&'a [String]),
    /// Up to five values of these columns, in order, of rows holding a NULL in any of them, each as its columns' text (`NULL` for a NULL) joined by `, `.
    NullKeyExamples(&'a [String]),
    /// The distinct values of the column named second among rows holding a NULL in any of the first, in order: the files whose rows have NULL keys.
    NullKeyFiles(&'a [String], &'a str),
    /// Up to this many distinct values of these columns, in order, each as its columns' text (`NULL` for a NULL) joined by `, `.
    KeyValues(&'a [String], u64),
    /// The distinct pairs of `file_column` and `key` values (as `KeyValues` gives them) among the relation's rows, only those whose values a row of `held_by` holds when set, in order, each as the file's length in characters, `:`, the file, then the values: which files hold which key values.
    KeyFiles {
        key: &'a [String],
        file_column: &'a str,
        held_by: Option<&'a TableName>,
    },
}

/// A cursor range a query keeps to: the rows whose `column` (of `column_type`) lies in `from <= value < to`, either bound open when `None`.
#[derive(Debug, Clone, Copy)]
pub struct CursorRange<'a> {
    pub column: &'a str,
    pub column_type: &'a crate::column_types::models::ColumnType,
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
}
