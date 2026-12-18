//! A `session` source: tables read through a connection the caller attaches, by the source of the warehouse its session is on (Snowflake's, or DuckDB's for a DuckDB or MotherDuck session), each read unloaded to Parquet files SQLLoad reads on this machine.

pub mod main;
