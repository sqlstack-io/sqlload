pub(in crate::adapters) mod _append_batch;
pub(in crate::adapters) mod _chunk_parquet;
#[cfg(feature = "duckdb")]
pub(in crate::adapters) mod _open_bridge;
pub(crate) mod fork_connection;
pub(crate) mod run_statement;
#[cfg(feature = "duckdb")]
pub(crate) mod stream_rows;
