use crate::adapters::bigquery::models::{BigQueryDestination, BigQueryWriter};
use crate::adapters::clickhouse::models::{ClickHouseDestination, ClickHouseWriter};
use crate::adapters::databricks::models::{DatabricksDestination, DatabricksWriter};
use crate::adapters::duckdb::models::{DuckDbDestination, DuckDbWriter};
use crate::adapters::files::models::{FilesDestination, ParquetFiles};
use crate::adapters::postgres::models::{PostgresDestination, PostgresWriter};
use crate::adapters::snowflake::models::{SnowflakeDestination, SnowflakeWriter};

/// A load's memory share held on a destination given one (see [`with_memory_share`](crate::adapters::dispatch::main::session::with_memory_share::with_memory_share)): dropping it ends the share.
#[derive(Debug)]
pub struct MemoryShareHold {
    #[cfg(feature = "duckdb")]
    pub(crate) _held: crate::adapters::duckdb::models::InstanceShare,
}

/// An open destination.
#[derive(Debug, Clone)]
pub enum Destination {
    DuckDb(DuckDbDestination),
    Snowflake(Box<SnowflakeDestination>),
    Databricks(Box<DatabricksDestination>),
    BigQuery(Box<BigQueryDestination>),
    Postgres(Box<PostgresDestination>),
    ClickHouse(Box<ClickHouseDestination>),
    /// Parquet files in an s3, gcs or filesystem connection.
    Files(Box<FilesDestination>),
}

/// One table's write session, on the destination it loads into.
#[derive(Debug)]
pub enum Writer {
    DuckDb(DuckDbWriter),
    Snowflake(Box<SnowflakeWriter>),
    Databricks(Box<DatabricksWriter>),
    BigQuery(Box<BigQueryWriter>),
    Postgres(Box<PostgresWriter>),
    ClickHouse(Box<ClickHouseWriter>),
    Files(ParquetFiles),
}
