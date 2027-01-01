use crate::column_types::models::ColumnType;
use crate::files_source::models::{
    Codec, Compression, FilesEncoding, SourceFormat, UnmatchedPaths,
};
use crate::project::models::OnChangedFiles;
use crate::store_paths::models::StoreKind;

/// Listed files, as (key, modified ms), and the order a merge applies them in.
pub(crate) struct MergeOrderTestCase {
    pub(crate) description: &'static str,
    pub(crate) order: crate::files_source::models::FilesOrder,
    pub(crate) files: &'static [(&'static str, i64)],
    pub(crate) expected_keys: &'static [&'static str],
}

pub(crate) struct SelectFilesTestCase {
    pub(crate) description: &'static str,
    /// Loaded files and their versions.
    pub(crate) loaded: &'static [(&'static str, &'static str)],
    /// Files a `delete_insert` on the cursor holds, and their versions.
    pub(crate) held: &'static [(&'static str, &'static str)],
    /// Whether loaded files leave the folder (`after_load`).
    pub(crate) removed: bool,
    /// The table's `on_changed_files`.
    pub(crate) on_changed: OnChangedFiles,
    pub(crate) cursor_type: Option<ColumnType>,
    pub(crate) bounds: (Option<&'static str>, Option<&'static str>),
    /// The table's `cursor_start`.
    pub(crate) cursor_start: Option<&'static str>,
    /// The keys chosen, or the error text.
    pub(crate) expected_keys: Result<&'static [&'static str], &'static str>,
    /// The keys of the late files the load warns of.
    pub(crate) expected_late: &'static [&'static str],
    /// The names of the loaded files listed at another version that the load reads again.
    pub(crate) expected_changed: &'static [&'static str],
}

pub(crate) struct FileSelectionTestCase {
    pub(crate) description: &'static str,
    pub(crate) keys: &'static [&'static str],
    pub(crate) format: SourceFormat,
    pub(crate) compression: Compression,
    /// The source's `pattern`, which replaces the format's suffixes.
    pub(crate) pattern: Option<&'static str>,
    /// The keys read as data files, each with the decompression it is read with.
    pub(crate) expected_files: &'static [(&'static str, Codec)],
}

pub(crate) struct FileNamesTestCase {
    pub(crate) description: &'static str,
    pub(crate) format: SourceFormat,
    pub(crate) compression: Compression,
    pub(crate) expected_names: &'static str,
}

pub(crate) struct DiscoverTextFilesTestCase {
    pub(crate) description: &'static str,
    pub(crate) encoding: FilesEncoding,
    /// Files written under the folder, as (key, contents); `.gz` keys are gzip-compressed first.
    pub(crate) files: &'static [(&'static str, &'static str)],
    /// The columns found, as `name:type` in order (`name:!` for one without a type); or the error text.
    pub(crate) expected_columns: Result<&'static str, &'static str>,
    /// The schema problems found, joined by `;`.
    pub(crate) expected_problems: &'static str,
}

pub(crate) struct ReadTextFilesTestCase<'a> {
    pub(crate) description: &'static str,
    pub(crate) encoding: FilesEncoding,
    pub(crate) files: &'static [(&'static str, &'static str)],
    /// Files written after the schema is sampled, standing in for files outside the sample; read with the rest.
    pub(crate) unsampled: &'static [(&'static str, &'static str)],
    /// `exclude_columns` patterns.
    pub(crate) exclude: &'static [&'static str],
    /// Types pinned over the inferred ones, by column name.
    pub(crate) pinned: &'a [(&'static str, ColumnType)],
    /// Every row read, as `|`-separated values (`NULL` for NULL) without the source-file columns, one per line; or the error text.
    pub(crate) expected_rows: Result<&'static str, &'static str>,
}

pub(crate) struct MergeColumnsTestCase {
    pub(crate) description: &'static str,
    /// Whether int and float widen to float (JSON and CSV) or conflict (Parquet).
    pub(crate) widen_numbers: bool,
    pub(crate) newer: ColumnType,
    pub(crate) older: ColumnType,
    /// The column's pinned type, if any.
    pub(crate) pinned: Option<ColumnType>,
    pub(crate) expected_type: ColumnType,
    /// The problems joined by `; `, or empty for none.
    pub(crate) expected_problems: &'static str,
}

pub(crate) struct FlattenJsonTestCase {
    pub(crate) description: &'static str,
    /// One NDJSON object.
    pub(crate) text: &'static str,
    /// The flattened record's fields as `name=value` joined by `|`, then ` made ` and the names flattening made or replaced joined by `,`; or the error text.
    pub(crate) expected_flattened: Result<&'static str, &'static str>,
}

pub(crate) struct SplitJsonTestCase {
    pub(crate) description: &'static str,
    pub(crate) by_line: bool,
    pub(crate) max_record_bytes: usize,
    /// The file, fed in chunks of this many bytes.
    pub(crate) text: &'static str,
    pub(crate) chunk_bytes: usize,
    /// The lines the objects start on, or the error text.
    pub(crate) expected_lines: Result<&'static [u64], &'static str>,
}

pub(crate) struct TrackCsvTestCase {
    pub(crate) description: &'static str,
    pub(crate) max_record_bytes: usize,
    pub(crate) text: &'static str,
    pub(crate) chunk_bytes: usize,
    /// The first record's fields joined by `|`, or the error text from reading the first record or following the whole file.
    pub(crate) expected_first: Result<&'static str, &'static str>,
}

pub(crate) struct SkippedFilesTestCase {
    pub(crate) description: &'static str,
    pub(crate) encoding: FilesEncoding,
    pub(crate) files: &'static [(&'static str, &'static str)],
    /// Files read and files skipped.
    pub(crate) expected_counts: (usize, usize),
}

pub(crate) struct LoaderColumnsTestCase {
    pub(crate) description: &'static str,
    /// The columns a file has.
    pub(crate) found: &'static [&'static str],
    /// The columns kept, then those dropped as the file spells them.
    pub(crate) expected_columns: (&'static [&'static str], &'static [&'static str]),
}

pub(crate) struct BatchFootersTestCase {
    pub(crate) description: &'static str,
    /// Read the footer before the file's own footer is broken, and reuse it.
    pub(crate) reuse: bool,
    /// Instead, read a batch of two files with one relative key from two folders (as `--reload` with `move_to` does), of three rows and one, with their footers read first.
    pub(crate) same_key: bool,
    /// The rows read, or `failed`.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct DirectRefusalTestCase {
    pub(crate) description: &'static str,
    pub(crate) data_type: arrow_schema::DataType,
    pub(crate) expected_exact: bool,
}

pub(crate) struct FooterZoneTestCase {
    pub(crate) description: &'static str,
    pub(crate) written: arrow_schema::DataType,
    pub(crate) embedded_schema: bool,
    pub(crate) expected_read: arrow_schema::DataType,
    pub(crate) expected_exact: bool,
}

pub(crate) struct StoredColumnTestCase {
    pub(crate) description: &'static str,
    /// The Parquet schema, its column named `at`.
    pub(crate) message: &'static str,
    /// The embedded Arrow schema's type for `at`.
    pub(crate) embedded: Option<arrow_schema::DataType>,
    pub(crate) expected_read: arrow_schema::DataType,
    /// How a stage read returns the column, or the end of why it is refused.
    pub(crate) expected: Result<crate::files_source::models::StoredRead, &'static str>,
}

/// A file's one column with only an older converted type, and how SQLLoad reads it.
pub(crate) struct ConvertedColumnTestCase {
    pub(crate) description: &'static str,
    pub(crate) physical: parquet::basic::Type,
    pub(crate) converted: parquet::basic::ConvertedType,
    /// Precision and scale, for a decimal.
    pub(crate) decimal: (i32, i32),
    /// The Arrow type SQLLoad reads the column as, or `None` to read it as the file's own.
    pub(crate) read_as: Option<arrow_schema::DataType>,
    /// How a stage read returns the column, or the end of why it is refused.
    pub(crate) expected_read: Result<crate::files_source::models::StoredRead, &'static str>,
}

pub(crate) struct StoredRefusalTestCase {
    pub(crate) description: &'static str,
    pub(crate) data_type: arrow_schema::DataType,
    /// The Parquet schema of a column the file holds, or `None` for no such column.
    pub(crate) message: Option<&'static str>,
    /// How a stage read returns the column, or why it is refused.
    pub(crate) expected_read: Result<crate::files_source::models::StoredRead, &'static str>,
}

/// A file under `path_columns = "{region}/*.parquet"` with `unmatched_paths = "null"` that holds its own `region` column.
pub(crate) struct UnmatchedNullTestCase {
    pub(crate) description: &'static str,
    pub(crate) key: &'static str,
    /// The loaded `region` values joined by `,`, NULL as `NULL`.
    pub(crate) expected_region: &'static str,
}

/// A file's values under `relative_path_column = "file_path"`, with or without a `path_columns` template.
pub(crate) struct RelativePathTestCase {
    pub(crate) description: &'static str,
    pub(crate) template: Option<&'static str>,
    pub(crate) key: &'static str,
    /// The file's values as `name=value` joined by `,`.
    pub(crate) expected_values: &'static str,
}

/// A `cursor_column` over `path_columns = "{day:date}/*"` with `relative_path_column = "file_path"`, and why it is refused.
pub(crate) struct CursorProblemTestCase {
    pub(crate) description: &'static str,
    pub(crate) cursor: &'static str,
    pub(crate) unmatched: UnmatchedPaths,
    /// The start of the refusal; empty for none.
    pub(crate) expected_problem: &'static str,
}

pub(crate) struct PathColumnsTestCase {
    pub(crate) description: &'static str,
    pub(crate) template: &'static str,
    pub(crate) unmatched: UnmatchedPaths,
    pub(crate) key: &'static str,
    /// The file's values as `name=value` joined by `,`; `None` when the file is skipped.
    pub(crate) expected_values: Option<&'static str>,
    /// The start of the file's problem; empty for none.
    pub(crate) expected_problem: &'static str,
}

pub(crate) struct PathTemplateErrorTestCase {
    pub(crate) description: &'static str,
    pub(crate) template: &'static str,
    pub(crate) expected_error: &'static str,
}

pub(crate) struct ConstantColumnsTestCase {
    pub(crate) description: &'static str,
    /// The constants as TOML.
    pub(crate) toml: &'static str,
    /// Each column as `name:type=value` joined by `,`, when they type.
    pub(crate) expected_columns: Option<&'static str>,
    /// The start of the error; empty for none.
    pub(crate) expected_error: &'static str,
}

pub(crate) struct NestedParquetTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    /// The column of `nested_parquet_column`'s file read.
    pub(crate) column: &'static str,
    /// The column's planned type.
    pub(crate) expected_type: &'static str,
    /// Each row's value, `|`-separated (`NULL` for NULL).
    pub(crate) expected_values: &'static str,
}

pub(crate) struct FooterColumnsTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    /// The Arrow type of the file's one column.
    pub(crate) written: arrow_schema::DataType,
    /// The portable type the footer reads back as.
    pub(crate) expected_type: &'static str,
}

pub(crate) struct AfterLoadTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    pub(crate) after_load: crate::files_source::models::AfterLoad,
    /// Files written first, by path below the store's root, such as `events/a.csv`.
    pub(crate) files: &'static [(&'static str, &'static str)],
    /// The keys below `events/` whose rows committed.
    pub(crate) loaded: &'static [&'static str],
    /// Files rewritten, by path below the root, after the loaded ones were listed.
    pub(crate) rewritten: &'static [(&'static str, &'static str)],
    /// The report as `action status files failed`, or `none`.
    pub(crate) expected_report: &'static str,
    /// Every file left below the root, sorted, as `path=contents`.
    pub(crate) expected_files: &'static [&'static str],
}

pub(crate) struct MoveToTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    /// The connection's store.
    pub(crate) store: StoreKind,
    pub(crate) path: &'static str,
    pub(crate) move_to: &'static str,
    /// The store key prefix files move below, or `Err(())` when `move_to` is refused.
    pub(crate) expected_prefix: Result<&'static str, ()>,
}

pub(crate) struct LateWarningTestCase {
    pub(crate) description: &'static str,
    /// Each late file's key below `events/` and the rows its Parquet file holds.
    pub(crate) late: &'static [(&'static str, i64)],
    /// Text the warning must contain, or `None` when there is no warning.
    pub(crate) expected_warning: Option<&'static str>,
}

/// Parquet files planned newest first, each giving column `v` one Arrow type.
pub(crate) struct NullParquetColumnTestCase {
    pub(crate) description: &'static str,
    pub(crate) files: &'static [arrow_schema::DataType],
    pub(crate) expected_type: ColumnType,
    pub(crate) expected_only_nulls: bool,
    /// Why a warehouse reading the files itself, and Snowflake's own read, would not load it exactly.
    pub(crate) expected_refusals: (Option<&'static str>, Option<&'static str>),
    /// The problems joined by `; `, or empty for none.
    pub(crate) expected_problems: &'static str,
}

pub(crate) struct ParquetRecordsTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    /// Each row's JSON as SQLLoad's reader writes it, `|`-separated.
    pub(crate) expected_rows: &'static str,
    /// How Snowflake's refusal of reading the rows itself begins and ends.
    pub(crate) expected_snowflake_refusal: (&'static str, &'static str),
    /// Whether other warehouses leave the rows to SQLLoad's reader.
    pub(crate) expected_others_refused: bool,
}

pub(crate) struct SnowflakeNestedTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    /// The columns of the file, each with one NULL row: `snowflake_refusal` reads the first alone, `record_refusal` the whole file.
    pub(crate) columns: Vec<(&'static str, arrow_schema::DataType)>,
    /// Text Snowflake's refusal of reading the first column itself holds, or `None` when it reads it.
    pub(crate) expected_column_refusal: Option<&'static str>,
    /// Text Snowflake's refusal of reading the file's rows whole holds, or `None` when it reads them.
    pub(crate) expected_record_refusal: Option<&'static str>,
}

pub(crate) struct MergedReadTestCase {
    /// What the case checks.
    pub(crate) description: &'static str,
    /// How the newer file's stage read returns the column.
    pub(crate) newer: crate::files_source::models::StoredRead,
    /// How the older file's stage read returns it.
    pub(crate) older: crate::files_source::models::StoredRead,
    /// Snowflake's refusal of reading the merged column itself, or `None`.
    pub(crate) expected_refusal: Option<&'static str>,
}

/// A files table's columns as their files hold them (with whether a file embeds a time zone other than UTC), the pins and format it is read with, and the notes `plan` shows of the conversions the pins make in place.
pub(crate) struct ConversionNotesTestCase {
    pub(crate) description: &'static str,
    pub(crate) format: crate::files_source::models::SourceFormat,
    pub(crate) columns: Vec<(&'static str, crate::column_types::models::ColumnType, bool)>,
    pub(crate) pinned: Vec<(&'static str, crate::column_types::models::ColumnType)>,
    pub(crate) expected_notes: Vec<&'static str>,
}

/// The zones one Parquet column's timestamps carry in each file, newest first, and whether the merged column is in a zone other than UTC.
pub(crate) struct LocalZoneTestCase {
    pub(crate) description: &'static str,
    pub(crate) zones: &'static [Option<&'static str>],
    pub(crate) expected_local_zone: bool,
}
