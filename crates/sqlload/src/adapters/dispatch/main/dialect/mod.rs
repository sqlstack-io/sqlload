#[cfg(test)]
pub(in crate::adapters) mod _every_warehouse;
pub mod connection_warehouse;
pub mod files_destination;
pub mod source_binds_text;
pub mod source_dialect;
pub mod sql_adapter;
pub mod writes_duckdb;
