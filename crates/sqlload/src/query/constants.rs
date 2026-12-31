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
