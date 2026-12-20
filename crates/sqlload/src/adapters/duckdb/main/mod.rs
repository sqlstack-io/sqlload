pub(in crate::adapters) mod _append_batch;
#[cfg(feature = "duckdb")]
pub(in crate::adapters) mod _apply_share;
pub(in crate::adapters) mod _check_files;
pub(in crate::adapters) mod _connect_caller;
pub(in crate::adapters) mod _describe_table;
pub(in crate::adapters) mod _direct_problem;
pub(in crate::adapters) mod _execute_statements;
pub(in crate::adapters) mod _open_bucket;
#[cfg(feature = "duckdb")]
pub(in crate::adapters) mod _open_destination;
#[cfg(feature = "duckdb")]
pub(in crate::adapters) mod _open_duckdb;
#[cfg(feature = "duckdb")]
pub(in crate::adapters) mod _open_motherduck;
#[cfg(feature = "duckdb")]
pub(in crate::adapters) mod _open_target;
pub(in crate::adapters) mod _own_connection;
pub(in crate::adapters) mod _pull_files;
pub(in crate::adapters) mod _query_text;
pub(in crate::adapters) mod _query_texts;
pub(in crate::adapters) mod _stage_problems;
pub(in crate::adapters) mod _table_shape;
pub(in crate::adapters) mod _variant_problems;
