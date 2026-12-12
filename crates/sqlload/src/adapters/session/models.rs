use std::sync::Arc;

use crate::adapters::session::types::{CallerConnection, CallerSession};
use crate::adapters::snowflake::models::ExternalStage;
use crate::column_types::models::Warehouse;
use crate::project::models::{LoadMethod, MotherDuckLoadMethod};

/// A connection the caller attaches to a project by name (as `ConnectionConfig::Session`, which no project file can write): the warehouse its SQL is rendered for, and the caller's connection that runs it.
#[derive(Debug, Clone)]
pub struct SessionConnection {
    /// Any warehouse but Parquet files.
    pub warehouse: Warehouse,
    /// A DuckDB connection that is MotherDuck's.
    pub motherduck: bool,
    /// The database tables load into, which every name SQLLoad renders is qualified with; a target's `database` overrides it. `None` where the warehouse has no level above schemas (ClickHouse) or the session's current one is meant.
    pub database: Option<String>,
    pub caller: Arc<dyn CallerConnection>,
    /// The warehouse connection's SQLLoad keys as the caller has them, such as `load_method`, which SQLLoad parses for the connection's kind when it connects; a key it cannot honour through a caller's session fails then, never ignored. Empty sets none.
    pub options: serde_json::Map<String, serde_json::Value>,
}

/// The keys a caller's Snowflake session takes: `load_method`, only `external_stage` with an existing stage's `name`, whose covered files Snowflake `COPY`s in place.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeSessionOptions {
    #[serde(default)]
    pub load_method: Option<Box<LoadMethod>>,
}

/// The keys a caller's MotherDuck session takes: `load_method`, only `local`.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MotherDuckSessionOptions {
    #[serde(default)]
    pub load_method: Option<MotherDuckLoadMethod>,
}

/// The keys a caller's Databricks session takes: `volume`, the staging volume (`CATALOG.SCHEMA.VOLUME`) its files go through, as SQLLoad's own connection needs.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabricksSessionOptions {
    #[serde(default)]
    pub volume: Option<String>,
}

/// The keys a caller's session on DuckDB, BigQuery, ClickHouse or PostgreSQL takes: none.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoSessionOptions {}

impl SessionConnection {
    /// The connection kind this one stands in for, as `kind` spells it.
    pub fn kind(&self) -> &'static str {
        match (self.warehouse, self.motherduck) {
            (Warehouse::DuckDb, true) => "motherduck",
            (Warehouse::DuckDb, false) => "duckdb",
            (Warehouse::Snowflake, _) => "snowflake",
            (Warehouse::Databricks, _) => "databricks",
            (Warehouse::BigQuery, _) => "bigquery",
            (Warehouse::Postgres, _) => "postgres",
            (Warehouse::ClickHouse, _) => "clickhouse",
            (Warehouse::Parquet, _) => "filesystem",
        }
    }
}

/// An open session destination: the connection, the database names are qualified with, and its session, opened on first use; each table loading gets a destination with a session of its own.
#[derive(Debug, Clone)]
pub struct SessionDestination {
    pub connection: SessionConnection,
    pub database: Option<String>,
    pub session: Arc<tokio::sync::OnceCell<Arc<dyn CallerSession>>>,
    /// Held while schema changes run, so tables loading at once never change the catalog together.
    pub ddl: Arc<tokio::sync::Mutex<()>>,
    /// The existing external stage the connection's `load_method` names, which Snowflake `COPY`s covered files from.
    pub stage: Option<Box<ExternalStage>>,
}

/// One table's write session through the caller's session: every batch goes into the staging table, as files SQLLoad writes in a folder of its own.
#[derive(Debug)]
pub struct SessionWriter {
    pub destination: SessionDestination,
    /// The batch's files uploaded to the stage, by name ([`SessionRows::StagedParquet`](crate::adapters::contract::models::SessionRows::StagedParquet)).
    pub staged: Vec<String>,
    /// Files written so far, for their names.
    pub written: u64,
    /// Where the files SQLLoad writes for the session wait until they load; removed with the writer.
    pub folder: tempfile::TempDir,
}

/// A route SQLLoad's own connection to `warehouse` takes that a caller's session does not, named as the session parity test names it, with why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsupportedRoute {
    /// The connection kind, as [`SessionConnection::kind`] spells it.
    pub warehouse: &'static str,
    /// The route, such as `pulls_from s3://` or `load_method external_stage storage_integration`.
    pub route: &'static str,
    pub reason: &'static str,
}

/// A call beyond running statements and queries that a caller's sessions may implement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Primitive {
    /// [`CallerSession::copy_in`](crate::adapters::session::types::CallerSession::copy_in).
    CopyIn,
    /// [`CallerSession::write_rows`](crate::adapters::session::types::CallerSession::write_rows).
    WriteRows,
    /// [`CallerSession::execute_bound`](crate::adapters::session::types::CallerSession::execute_bound).
    ExecuteBound,
    /// [`CallerSession::load_parquet`](crate::adapters::session::types::CallerSession::load_parquet).
    LoadParquet,
    /// [`CallerSession::query_named`](crate::adapters::session::types::CallerSession::query_named).
    NamedRows,
    /// [`CallerSession::execute`](crate::adapters::session::types::CallerSession::execute) runs Databricks' `PUT '<file>' INTO '/Volumes/...' OVERWRITE` of a file on this machine and `REMOVE '/Volumes/...'`, as a Databricks connector does once it allows local staging (`staging_allowed_local_path` in the Python connector) for SQLLoad's temporary folder.
    VolumeFiles,
    /// [`CallerSession::bigquery_job`](crate::adapters::session::types::CallerSession::bigquery_job) and [`CallerSession::bigquery_table`](crate::adapters::session::types::CallerSession::bigquery_table).
    BigQueryApi,
}
