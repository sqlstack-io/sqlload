#[path = "tests/test_bigquery_key.rs"]
mod bigquery_key;
#[path = "tests/test_clickhouse_dsn.rs"]
mod clickhouse_dsn;
#[path = "tests/test_config_lines.rs"]
mod config_lines;
#[path = "tests/test_config_schema.rs"]
mod config_schema;
#[path = "tests/test_databricks_sign_in.rs"]
mod databricks_sign_in;
#[path = "tests/test_databricks_warehouse_id.rs"]
mod databricks_warehouse_id;
#[path = "tests/helpers.rs"]
pub(crate) mod helpers;
#[path = "tests/test_is_project.rs"]
mod is_project;
#[cfg(unix)]
#[cfg(unix)]
#[path = "tests/test_libpq_files.rs"]
mod libpq_files;
#[path = "tests/test_parse_project.rs"]
mod parse_project;
#[path = "tests/test_parse_python_project.rs"]
mod parse_python_project;
#[path = "tests/test_postgres_address.rs"]
mod postgres_address;
#[path = "tests/test_snowflake_auth.rs"]
mod snowflake_auth;
#[path = "tests/test_snowflake_settings.rs"]
mod snowflake_settings;
#[path = "tests/test_types.rs"]
mod test_types;
#[path = "tests/test_unbuilt_destination.rs"]
mod unbuilt_destination;
