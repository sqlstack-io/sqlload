#[path = "tests/test_constant_batches.rs"]
mod constant_batches;
#[cfg(feature = "duckdb")]
#[path = "tests/test_existing_tables.rs"]
mod existing_tables;
#[path = "tests/helpers.rs"]
mod helpers;
#[path = "tests/test_key_nulls.rs"]
mod key_nulls;
#[cfg(feature = "duckdb")]
#[path = "tests/test_load_cancel.rs"]
mod load_cancel;
#[path = "tests/test_lookback_start.rs"]
mod lookback_start;
#[path = "tests/test_merged_files.rs"]
mod merged_files;
#[path = "tests/test_plan_lines.rs"]
mod plan_lines;
#[path = "tests/test_python_columns.rs"]
mod python_columns;
#[cfg(feature = "odbc")]
#[path = "tests/test_refused_bounds.rs"]
mod refused_bounds;
#[path = "tests/test_render_tally.rs"]
mod render_tally;
#[path = "tests/test_resolved_destinations.rs"]
mod resolved_destinations;
#[path = "tests/test_retryable_errors.rs"]
mod retryable_errors;
#[path = "tests/test_selectors.rs"]
mod selectors;
#[path = "tests/test_source_filter.rs"]
mod source_filter;
#[path = "tests/test_table_parses.rs"]
mod table_parses;
#[path = "tests/test_change_statements.rs"]
mod test_change_statements;
#[path = "tests/test_types.rs"]
mod test_types;
#[path = "tests/test_transform_reader.rs"]
mod transform_reader;
#[path = "tests/test_transform_versions.rs"]
mod transform_versions;
#[path = "tests/test_view_lines.rs"]
mod view_lines;
