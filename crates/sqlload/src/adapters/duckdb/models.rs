use std::sync::Arc;
#[cfg(feature = "duckdb")]
use std::sync::Mutex;

use crate::adapters::motherduck_bridge::models::BridgeConnection;

/// An open DuckDB database shared by the load's tasks.
#[derive(Debug, Clone)]
pub struct DuckDbDestination {
    pub connection: DuckDbConnection,
    /// Held while a load's tables change the schema, one at a time: DuckDB fails concurrent catalog changes with write-write conflicts.
    pub ddl: Arc<tokio::sync::Mutex<()>>,
    /// A MotherDuck database (`md:`), which reads files itself only from S3, on its servers.
    pub motherduck: bool,
    /// The version of Python's duckdb package the MotherDuck bridge runs, such as `1.5.6`; empty for the bundled DuckDB.
    pub bridge_duckdb: String,
    /// Its part of the run's memory budget, which cuts commits of large values into pieces; `None` without a budget.
    pub memory: Option<crate::memory_budget::models::DuckDbShare>,
    /// Without a share, the `memory_limit` DuckDB set itself, which a table's last row group is checked against before a checkpoint has to rewrite it; `None` on MotherDuck, which checkpoints on its servers.
    pub own_limit: Option<u64>,
    /// The bytes of large values committed to the database since its last checkpoint, which DuckDB holds in memory until then.
    pub unflushed: Arc<std::sync::atomic::AtomicU64>,
    /// The secret set on the database for each bucket, by bucket, shared by every table's connection: tables setting one at the same time conflict, so each is set before a table opens its transaction, and again only when it [is no longer current](crate::adapters::duckdb::_helpers::pull_sql::secret_current).
    pub secrets: Arc<tokio::sync::Mutex<std::collections::HashMap<String, SetSecret>>>,
    /// A MotherDuck target's `external_stage`; `None` sends each chunk from this machine.
    pub stage: Option<Arc<ExternalStage>>,
    /// A local DuckDB file, counted among the files this process's loads write while any clone of the destination lives; `None` for `:memory:`, MotherDuck and a caller's session.
    pub written: Option<Arc<WrittenFile>>,
}

/// A local DuckDB file a load writes, counted among the files this process's loads write until it is dropped (see [`claim`](WrittenFile::claim)).
#[derive(Debug)]
pub struct WrittenFile {
    pub path: std::path::PathBuf,
}

impl WrittenFile {
    /// The loads of this process writing each local DuckDB file now, by its canonical path. DuckDB's lock on a file keeps other processes out, but not another instance in this one (as the Python package runs loads, side by side), so only this count tells whether a staging table in the file can be another load's, still in use.
    fn files() -> &'static std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, usize>> {
        static FILES: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, usize>>,
        > = std::sync::OnceLock::new();
        FILES.get_or_init(Default::default)
    }

    /// Count a load writing the file at canonical `path`.
    pub fn claim(path: std::path::PathBuf) -> Self {
        let files = Self::files();
        let mut written = files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *written.entry(path.clone()).or_default() += 1;
        Self { path }
    }

    /// Whether this load is the only one of the process writing the file.
    pub fn alone(&self) -> bool {
        let files = Self::files();
        let written = files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        written.get(&self.path).copied().unwrap_or_default() <= 1
    }
}

/// The load no longer writes the file: it no longer counts.
impl Drop for WrittenFile {
    fn drop(&mut self) {
        let files = Self::files();
        let mut written = files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = written.get_mut(&self.path) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                written.remove(&self.path);
            }
        }
    }
}

/// Where a MotherDuck target's `external_stage` writes each chunk as zstd Parquet, which MotherDuck's servers read in the commit.
#[derive(Debug)]
pub struct ExternalStage {
    pub folder: crate::file_store::models::OpenFolder,
    /// Keep each chunk's file after its commit.
    pub keep: bool,
    /// Whether SQLLoad writes the prefix and MotherDuck reads it, checked once for the destination's tables.
    pub checked: tokio::sync::OnceCell<Result<(), String>>,
}

/// The chunks a table wrote to its [`ExternalStage`] that MotherDuck hasn't read yet, and those read inside the open transaction, whose files go after it commits.
#[derive(Debug, Default)]
pub struct StagedChunks {
    /// The `INSERT INTO … SELECT … FROM` the waiting chunks load with, up to their file list.
    pub insert: String,
    /// Each waiting chunk's key under the stage, with its rows.
    pub waiting: Vec<(String, u64)>,
    /// Chunks loaded in the open transaction.
    pub loaded: Vec<String>,
    /// Chunks written by this table so far, naming the next.
    pub written: u64,
    /// The waiting chunks go straight into the table or a build table, in a transaction [`DuckDbWriter::load_chunks`] opens.
    pub transaction: bool,
}

/// A bucket's secret as it was set: a hash of its statement and parameters, never the keys themselves; whether DuckDB resolved its keys through the AWS credential chain, once, when it was set; and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetSecret {
    pub hash: u64,
    pub chain: bool,
    pub at: std::time::Instant,
}

/// Where a destination's SQL runs.
#[derive(Debug, Clone)]
pub enum DuckDbConnection {
    /// The DuckDB SQLLoad bundles.
    #[cfg(feature = "duckdb")]
    Local(Arc<Mutex<duckdb::Connection>>),
    /// MotherDuck, through the bridge's DuckDB (`adapters::motherduck_bridge`), as MotherDuck doesn't accept SQLLoad's DuckDB yet.
    Bridge(BridgeConnection),
    /// A caller's session on DuckDB or MotherDuck, which runs SQLLoad's statements as written.
    Caller(Box<crate::adapters::session::models::SessionDestination>),
}

/// DuckDB's SQL dialect.
#[derive(Debug, Clone, Copy, Default)]
pub struct DuckDbSql;

/// One table's write session on DuckDB: Arrow batches appended inside a transaction on the table's own connection.
#[derive(Debug)]
pub struct DuckDbWriter {
    pub destination: DuckDbDestination,
    /// A transaction is open on the table's connection.
    pub open_transaction: bool,
    /// Under an [`ExternalStage`], its chunks.
    pub staged: Box<StagedChunks>,
}

/// The keys a caller's MotherDuck session takes: `load_method`, only `local`.
#[derive(Debug, Default, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MotherDuckCallerOptions {
    #[serde(default)]
    #[schemars(extend("x-sqlload-applies-to" = ["sources", "python_tables"]))]
    pub load_method: Option<crate::project::models::MotherDuckLoadMethod>,
}
