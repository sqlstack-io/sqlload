//! The name an unload gives each read column.

/// The name the unload of a Snowflake source writes its read column `index` (from 0) under, and every reader of the unload reads it by: `SQLLOAD_COLUMN_1`, `SQLLOAD_COLUMN_2`... An unquoted-style upper-case name, so a caller's session that folds quoted identifiers to upper case (`QUOTED_IDENTIFIERS_IGNORE_CASE`) leaves it as written, and two columns whose names differ only in case still get two names.
pub fn unloaded_column(index: usize) -> String {
    format!("SQLLOAD_COLUMN_{}", index + 1)
}
