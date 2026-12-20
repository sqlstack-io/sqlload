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
    /// DuckDB refused the checkpoint a load's memory share starts with, so deletes an earlier run committed may wait for a later checkpoint, which renumbers the row ids after them: a merge can't rebuild its table beside itself, as that copies rows by row id.
    pub unvacuumed: bool,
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

/// A load's share held on a DuckDB database SQLLoad opened itself, which loads running at once through the same database share (see [`hold`](InstanceShare::hold)): while any is held, the database's `memory_limit` and threads are the sum of the shares held on it, and it checkpoints only when SQLLoad says; dropping the last restores what the database had before the first.
#[cfg(feature = "duckdb")]
#[derive(Debug)]
pub struct InstanceShare {
    pub(crate) connection: Arc<Mutex<duckdb::Connection>>,
    /// This share among those held on the database.
    pub(crate) id: u64,
    /// This share's start couldn't checkpoint the database (see [`DuckDbDestination::unvacuumed`]).
    pub(crate) unvacuumed: bool,
}

/// The shares held on one DuckDB database, the next one's id, and each of its [`SHARE_SETTINGS`](crate::adapters::duckdb::constants::SHARE_SETTINGS) before the first, as DuckDB prints them.
#[cfg(feature = "duckdb")]
#[derive(Debug, Default)]
pub struct HeldShares {
    pub(crate) shares: std::collections::BTreeMap<u64, crate::memory_budget::models::DuckDbShare>,
    pub(crate) next: u64,
    pub(crate) before: Vec<(&'static str, String)>,
    /// The last checkpoint a share's start tried failed, so the next share tries again (see [`DuckDbDestination::unvacuumed`]).
    pub(crate) unvacuumed: bool,
}

#[cfg(feature = "duckdb")]
impl InstanceShare {
    /// The shares held on each database, by its shared connection's address, which stays its own while a share holds the connection.
    fn databases() -> &'static Mutex<std::collections::HashMap<usize, HeldShares>> {
        static DATABASES: std::sync::OnceLock<Mutex<std::collections::HashMap<usize, HeldShares>>> =
            std::sync::OnceLock::new();
        DATABASES.get_or_init(Mutex::default)
    }

    /// Hold `share` on the database `connection` shares: with the shares already held on it, its `memory_limit` and threads become their sum and it checkpoints only when SQLLoad says; on the first, its settings from before are kept to restore, and what an earlier run left in its write-ahead log, which DuckDB read back into memory as it opened and holds until a checkpoint, is checkpointed within the new limit, as a budgeted open does. A checkpoint DuckDB refuses, as another load's transaction is open, is logged, and the load's own checkpoints write it later; until a later share's checkpoint succeeds, each share tries again, and a share whose start couldn't checkpoint the database rebuilds no table beside itself. Fails when DuckDB refuses the settings, holding nothing.
    pub fn hold(
        connection: &Arc<Mutex<duckdb::Connection>>,
        share: crate::memory_budget::models::DuckDbShare,
    ) -> Result<Self, crate::adapters::duckdb::errors::DuckDbError> {
        let mut databases = Self::databases()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let database = connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = Arc::as_ptr(connection) as usize;
        let first = !databases.contains_key(&key);
        let held = match databases.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let before: Result<
                    Vec<(&'static str, String)>,
                    crate::adapters::duckdb::errors::DuckDbError,
                > = (crate::adapters::duckdb::constants::SHARE_SETTINGS.into_iter())
                    .map(|name| Ok((name, HeldShares::setting(&database, name)?)))
                    .collect();
                entry.insert(HeldShares {
                    before: before?,
                    ..HeldShares::default()
                })
            }
        };
        let id = held.next;
        held.next += 1;
        held.shares.insert(id, share);
        if let Err(error) = held.settle(&database) {
            held.shares.remove(&id);
            if let Err(restore) = held.settle(&database) {
                tracing::warn!(%restore, "DuckDB refused its settings back after a load's memory share failed");
            }
            databases.retain(|_, held| !held.shares.is_empty());
            return Err(error);
        }
        if first || held.unvacuumed {
            held.unvacuumed = database
                .execute_batch(crate::adapters::duckdb::constants::CHECKPOINT_STATEMENT)
                .inspect_err(|error| tracing::warn!(%error, "DuckDB couldn't checkpoint what it held as the load's memory share started; the load's own checkpoints write it, and its merges don't rebuild a table beside itself"))
                .is_err();
        }
        let unvacuumed = held.unvacuumed;
        drop(database);
        Ok(Self {
            connection: connection.clone(),
            id,
            unvacuumed,
        })
    }
}

#[cfg(feature = "duckdb")]
impl HeldShares {
    /// Set `database` to the sum of the shares held on it, or, with none, back to what it had before the first: each setting reset to DuckDB's default when that is what it had, else set to it as DuckDB printed it.
    fn settle(
        &self,
        database: &duckdb::Connection,
    ) -> Result<(), crate::adapters::duckdb::errors::DuckDbError> {
        if self.shares.is_empty() {
            for (name, before) in &self.before {
                database.execute_batch(&format!("RESET {name}"))?;
                if Self::setting(database, name)? != *before {
                    database.execute_batch(&format!("SET {name} = '{before}'"))?;
                }
            }
            return Ok(());
        }
        let memory_limit: u64 = self.shares.values().map(|share| share.memory_limit).sum();
        let threads: u64 = self.shares.values().map(|share| share.threads).sum();
        Ok(database.execute_batch(&format!(
            "{}; SET memory_limit = '{}KiB'; SET threads = {threads}",
            crate::adapters::duckdb::constants::NO_AUTOCHECKPOINT,
            memory_limit / 1024
        ))?)
    }

    /// `database`'s setting `name` as DuckDB prints it.
    fn setting(
        database: &duckdb::Connection,
        name: &str,
    ) -> Result<String, crate::adapters::duckdb::errors::DuckDbError> {
        Ok(database.query_row(
            &format!("SELECT current_setting('{name}')::VARCHAR"),
            [],
            |row| row.get(0),
        )?)
    }
}

/// The load's share no longer counts: the database takes the sum of the shares still held on it, or, after the last, its settings from before the first; a database refusing them is logged.
#[cfg(feature = "duckdb")]
impl Drop for InstanceShare {
    fn drop(&mut self) {
        let mut databases = Self::databases()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let database = self
            .connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = Arc::as_ptr(&self.connection) as usize;
        let Some(held) = databases.get_mut(&key) else {
            return;
        };
        held.shares.remove(&self.id);
        if let Err(error) = held.settle(&database) {
            tracing::warn!(%error, "DuckDB refused its settings back after a load's memory share ended");
        }
        databases.retain(|_, held| !held.shares.is_empty());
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
