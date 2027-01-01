#[path = "tests/test_bigquery_catalog.rs"]
mod bigquery_catalog;
#[path = "tests/test_bigquery_columns.rs"]
mod bigquery_columns;
#[path = "tests/test_bigquery_params.rs"]
mod bigquery_params;
#[path = "tests/test_databricks_columns.rs"]
mod databricks_columns;
#[cfg(feature = "duckdb")]
#[path = "tests/test_motherduck.rs"]
mod motherduck;
#[path = "tests/test_params.rs"]
mod params;
#[path = "tests/test_types.rs"]
mod test_types;
