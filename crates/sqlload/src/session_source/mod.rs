//! A `session` source: tables read through a connection the caller attaches, by the source of the warehouse its session is on (Snowflake's, BigQuery's, Databricks', or DuckDB's for a DuckDB or MotherDuck session), each read written to files SQLLoad reads on this machine: Parquet that DuckDB or Snowflake unloads, or Arrow that a BigQuery or Databricks client reads in bulk.

pub(crate) mod _helpers;
pub mod main;
