use arrow_array::RecordBatch;

use crate::row_batches::models::{JsonLayout, NonFinite};

pub(crate) struct JsonRowsTestCase {
    pub(crate) description: &'static str,
    pub(crate) layout: JsonLayout,
    pub(crate) path: Option<&'static str>,
    pub(crate) batch_rows: usize,
    pub(crate) text: &'static str,
    /// Each batch rendered as `schema / rows`, or the error text.
    pub(crate) expected_batches: Result<&'static [&'static str], &'static str>,
}

pub(crate) struct MergeSchemaTestCase {
    pub(crate) description: &'static str,
    /// NDJSON texts, each read as one batch.
    pub(crate) batches: &'static [&'static str],
    /// Every batch cast to the settled merged schema, rendered as `schema / rows`.
    pub(crate) expected_table: &'static str,
}

pub(crate) struct NormaliseBatchTestCase {
    pub(crate) description: &'static str,
    pub(crate) batch: fn() -> RecordBatch,
    pub(crate) expected_batch: &'static str,
}

pub(crate) struct TokenSplitTestCase {
    pub(crate) description: &'static str,
    /// Each row's `items`, a `json` column holding SQLLoad's own text, unnested to `max_depth`.
    pub(crate) items: &'static [&'static str],
    /// Each row's `notes`, a `json` column the parent keeps.
    pub(crate) notes: &'static [&'static str],
    pub(crate) max_depth: u32,
    pub(crate) nonfinite: NonFinite,
    /// The parent rendered, then each child as `table = rendered`, or the error text.
    pub(crate) expected_batches: Result<&'static [&'static str], &'static str>,
}

pub(crate) struct NonFiniteTokensTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: &'static str,
    pub(crate) expected_masked: &'static str,
    /// The first token's value, as `NaN`, `inf` or `-inf`.
    pub(crate) expected_first: Option<&'static str>,
}

pub(crate) struct NonFiniteJsonTestCase {
    pub(crate) description: &'static str,
    pub(crate) batch: fn() -> RecordBatch,
    pub(crate) nonfinite: NonFinite,
    /// The normalised batch rendered as `schema / rows`, or the error text.
    pub(crate) expected_batch: Result<&'static str, &'static str>,
}

pub(crate) struct TextRowsTestCase {
    pub(crate) description: &'static str,
    pub(crate) column: arrow_array::ArrayRef,
    pub(crate) expected_values: &'static [Option<&'static str>],
}

pub(crate) struct FlattenBatchTestCase {
    pub(crate) description: &'static str,
    pub(crate) rows: &'static str,
    /// The objects to flatten.
    pub(crate) flatten: fn() -> crate::row_batches::models::FlattenObjects,
    /// Objects kept whole (pinned `json`).
    pub(crate) keep: &'static [&'static str],
    /// Columns pinned as another type.
    pub(crate) pinned: &'static [(&'static str, &'static str)],
    /// `exclude_columns` patterns.
    pub(crate) excluded: &'static [&'static str],
    pub(crate) max_depth: u32,
    pub(crate) expected_batch: Result<&'static str, &'static str>,
}

pub(crate) struct JsonListsTestCase {
    pub(crate) description: &'static str,
    /// JSON array texts, `None` for NULL.
    pub(crate) texts: &'static [Option<&'static str>],
    /// The type of each list's elements.
    pub(crate) element: crate::column_types::models::ColumnType,
    /// The lists joined by `|`, or the error up to its first `: `.
    pub(crate) expected_lists: Result<&'static str, &'static str>,
}

pub(crate) struct ProjectionTestCase {
    pub(crate) description: &'static str,
    pub(crate) layout: JsonLayout,
    pub(crate) batch_rows: usize,
    /// The `sl.field` specs as `sl.json(..., fields=...)` passes them, a JSON list.
    pub(crate) fields: Option<&'static str>,
    pub(crate) keep_record: Option<&'static str>,
    pub(crate) text: &'static str,
    /// Each batch rendered as `schema / rows`, or the error text.
    pub(crate) expected_batches: Result<&'static [&'static str], &'static str>,
}

pub(crate) struct ProjectionProblemTestCase {
    pub(crate) description: &'static str,
    pub(crate) fields: &'static [&'static str],
    pub(crate) keep_record: Option<&'static str>,
    pub(crate) cursor_column: Option<&'static str>,
    pub(crate) flatten: &'static [&'static str],
    pub(crate) masked: &'static [&'static str],
    pub(crate) naming: crate::load_naming::models::Naming,
    pub(crate) expected_problem: Option<&'static str>,
}

pub(crate) struct UnnestBatchTestCase {
    pub(crate) description: &'static str,
    /// NDJSON rows, read as one batch.
    pub(crate) rows: &'static str,
    pub(crate) unnest: fn() -> crate::row_batches::models::Unnest,
    pub(crate) max_depth: u32,
    /// Each row's id.
    pub(crate) ids: &'static [&'static str],
    /// Each row's root id, under a merge.
    pub(crate) roots: Option<&'static [&'static str]>,
    /// Under `unnest = "all"`, the fields already chosen as list fields (`true`) or not, as `path`, `chosen`.
    pub(crate) chosen: &'static [(&'static str, bool)],
    /// The objects to flatten, inside the list's items.
    pub(crate) flatten: fn() -> crate::row_batches::models::FlattenObjects,
    /// The parent rendered as `schema / rows`, then each child as `table = schema / rows`, then the choices made (`chosen: path=true,...`) under `"all"`, or the error text.
    pub(crate) expected_batches: Result<&'static [&'static str], &'static str>,
}

pub(crate) struct RawCellTestCase {
    pub(crate) description: &'static str,
    /// One raw JSON value.
    pub(crate) text: &'static str,
    /// The cell's debug text.
    pub(crate) expected_cell: &'static str,
}

pub(crate) struct FlattenMapTestCase {
    pub(crate) description: &'static str,
    /// The map: `m` (text to doubles), `s` (text to lists of doubles), `n` (text to maps of text to doubles) or `d` (text to dictionary-encoded doubles).
    pub(crate) column: &'static str,
    /// The paths flattened.
    pub(crate) flatten: &'static [&'static str],
    pub(crate) nonfinite: crate::row_batches::models::NonFinite,
    pub(crate) expected_batch: Result<&'static str, &'static str>,
}
