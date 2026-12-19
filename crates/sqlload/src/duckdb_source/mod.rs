//! DuckDB as a source: tables and views of a database file that `include` finds, and query tables, read as Arrow from a read-only connection; and the same through a caller's DuckDB or MotherDuck session, unloaded as Parquet. Without the `duckdb` feature, only what reads through a caller's session is compiled (its catalog, queries and column types), with the constants plans name the system by.

pub(crate) mod _helpers;
pub mod constants;
pub mod errors;
pub mod main;
pub mod models;

#[cfg(all(test, feature = "duckdb"))]
mod tests;
