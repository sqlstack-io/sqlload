/// The memory the OS lets this process use, and what limits it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryLimit {
    pub bytes: u64,
    pub origin: LimitOrigin,
}

/// What limits the process's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitOrigin {
    /// A cgroup's `memory.max` (or v1's `memory.limit_in_bytes`) below the machine's memory.
    Container,
    /// A Windows job object's process or job memory limit, below the machine's memory.
    JobObject,
    /// Nothing but the machine's memory.
    Machine,
}

/// `memory_limit` (or `--memory-limit`) as set: the memory a run stays under, or `off`, for no budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemorySetting {
    /// The budget, in bytes.
    Limit(u64),
    /// No budget: no watchdog, no pieces, and DuckDB's own `memory_limit` and threads.
    Off,
}

impl std::str::FromStr for MemorySetting {
    type Err = String;

    /// `off`, or a size such as `4GiB`.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.trim().eq_ignore_ascii_case("off") {
            true => Ok(Self::Off),
            false => crate::config::_helpers::units::parse_byte_size(text)
                .map(Self::Limit)
                .map_err(|error| format!("{error}, or off")),
        }
    }
}

impl<'de> serde::Deserialize<'de> for MemorySetting {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Number(u64),
            Text(String),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Number(bytes) => Ok(Self::Limit(bytes)),
            Raw::Text(text) => text.parse().map_err(serde::de::Error::custom),
        }
    }
}

/// Where the run's budget came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetOrigin {
    /// The project's `memory_limit`.
    Setting,
    /// `--memory-limit`.
    Flag,
    /// A share of the limit the OS sets.
    Detected,
    /// A reservation of `reserved` bytes from a [`SharedBudget`] the process's concurrent loads share, at most the project's `memory_limit` (`cap`) when it sets one.
    Shared { cap: Option<u64>, reserved: u64 },
}

/// What a run's budget is worked out from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetRequest {
    /// `--memory-limit`, else the project's `memory_limit`, and which.
    pub set: Option<(u64, BudgetOrigin)>,
    /// The limit the OS sets, when it can be read.
    pub limit: Option<MemoryLimit>,
    /// What the process holds already: the interpreter, drivers and libraries loaded.
    pub overhead: u64,
    /// The run's DuckDB and MotherDuck targets, each its own database.
    pub duckdb: usize,
    /// The most tables loading at once.
    pub concurrency: usize,
    /// The machine's cores.
    pub cores: u64,
}

/// The memory a run plans to stay under, and how it is shared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudget {
    pub bytes: u64,
    pub origin: BudgetOrigin,
    /// The limit the OS sets, when it can be read.
    pub limit: Option<MemoryLimit>,
    pub overhead: u64,
    /// Each DuckDB and MotherDuck target's share, when the run has one.
    pub duckdb: Option<DuckDbShare>,
    /// How many DuckDB and MotherDuck targets share `duckdb` each.
    pub duckdb_targets: usize,
    /// Each table's share: its read's buffers, the pages it requests ahead and the batches waiting to be written.
    pub table_share: u64,
    /// How many tables load at once: the run's concurrency, or fewer when that many shares don't fit.
    pub tables_at_once: usize,
}

/// One DuckDB or MotherDuck target's part of the budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DuckDbShare {
    /// All DuckDB holds, which is more than its `memory_limit`.
    pub bytes: u64,
    /// The `memory_limit` DuckDB is given.
    pub memory_limit: u64,
    pub threads: u64,
    /// The most one commit's large values hold.
    pub commit_bytes: u64,
    /// The large values committed since DuckDB's last checkpoint at which the next commit checkpoints.
    pub checkpoint_bytes: u64,
    /// The most a table's last row group's large values hold before its load stops.
    pub row_group_bytes: u64,
}

/// How a DuckDB merge updates the rows its staged keys match (see [`merge_route`](crate::memory_budget::main::merge_route::merge_route)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeRoute {
    /// In place, by `MERGE ... UPDATE`: DuckDB can read back the strings of the vectors holding them.
    InPlace,
    /// Into a table built beside the table from its own definition, which the rows the merge leaves are copied into, in pieces, before it is swapped in; `held`: the bytes DuckDB would hold reading back their strings in place, which a refusal names the `memory_limit` for.
    Rebuild { held: u64 },
}

/// A vector of rows a merge rebuilding its table beside itself copies into the new table (see [`copied_vectors`](crate::memory_budget::main::copied_vectors::copied_vectors)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeptVector {
    /// Its number: its rows' `rowid` over [`DUCKDB_VECTOR_ROWS`](crate::memory_budget::constants::DUCKDB_VECTOR_ROWS).
    pub vector: u64,
    /// The merge leaves every row of it, so its rows are copied by their range, without listing them.
    pub whole: bool,
    /// The bytes of strings copying it reads.
    pub bytes: u64,
    /// The rows of it the merge leaves, and the bytes of their strings, at the table's average width.
    pub kept: (u64, u64),
}

/// A run's memory budget as worked out before its targets connect, and what `plan` says of it.
#[derive(Debug, Clone, Default)]
pub struct RunMemory {
    /// `None` when the run has no budget: its limit is unknown, or it wasn't worked out (a run not from the command line).
    pub budget: Option<MemoryBudget>,
    /// `plan`'s `memory` line; `None` when it wasn't worked out.
    pub line: Option<String>,
    /// The line asks for something, so `plan` shows it without `-v` too: the run has no budget, or it lowers `concurrency`.
    pub asks: bool,
    /// Why the budget doesn't fit, which fails the plan.
    pub problem: Option<String>,
    /// The watchdog keeping a load under the budget, started when the load starts.
    pub guard: Option<std::sync::Arc<MemoryGuard>>,
    /// The run's part of a [`SharedBudget`], held until the last clone of the run's project drops; `None` without a shared budget.
    pub reservation: Option<std::sync::Arc<MemoryReservation>>,
}

/// A memory budget the process's concurrent loads reserve their plans from, watched by one watchdog against its bytes (see [`SharedBudget::new`]). Clones share it; two are equal when they are clones of one.
#[derive(Debug, Clone)]
pub struct SharedBudget {
    pub(crate) pool: std::sync::Arc<SharedPool>,
}

/// What a [`SharedBudget`]'s clones share.
#[derive(Debug)]
pub(crate) struct SharedPool {
    /// The budget, in bytes.
    pub(crate) bytes: u64,
    /// The budget as a refusal names it, with where it came from: `the 4 GiB shared memory budget (80% of the 5 GiB container limit)`.
    pub(crate) source: String,
    pub(crate) state: std::sync::Mutex<SharedState>,
    /// Wakes the runs waiting for memory when a reservation is released.
    pub(crate) freed: std::sync::Condvar,
    /// The guards of the loads reserving from it, which its watchdog reads together.
    pub(crate) runs: std::sync::Mutex<Vec<std::sync::Weak<MemoryGuard>>>,
    /// What the process holds now (the overhead).
    pub(crate) measure: fn() -> Result<u64, String>,
}

/// A [`SharedBudget`]'s accounts.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SharedState {
    pub(crate) overhead: u64,
    pub(crate) reserved: u64,
    pub(crate) peak_reserved: u64,
    pub(crate) peak_committed: u64,
    /// The reservations dropped to none since the overhead was measured, so the next reservation measures it again.
    pub(crate) stale: bool,
}

/// A [`SharedBudget`]'s accounts at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedBudgetSnapshot {
    /// The budget.
    pub bytes: u64,
    /// What the process held when the overhead was last measured: at the start, and at the first reservation after every reservation was released.
    pub overhead: u64,
    /// What the runs loading now have reserved.
    pub reserved: u64,
    /// The most ever reserved at once.
    pub peak_reserved: u64,
    /// The most the overhead and the reservations ever came to at once.
    pub peak_committed: u64,
}

/// A run's reservation from a [`SharedBudget`], released when dropped, however the run ends. Public as [`RunMemory::reservation`] holds it; a caller reads its size with [`MemoryReservation::bytes`].
#[derive(Debug)]
pub struct MemoryReservation {
    pub(crate) shared: SharedBudget,
    /// The bytes reserved: the run's DuckDB shares and its tables' shares.
    pub(crate) bytes: u64,
}

impl MemoryReservation {
    /// The bytes reserved: the run's DuckDB shares and its tables' shares.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

/// A run's wait for memory from a [`SharedBudget`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryWait {
    /// The run starts waiting: it needs `needed` bytes (its DuckDB shares and one table's 64 MiB) and `free` are unreserved.
    Waiting { needed: u64, free: u64 },
    /// The run got its reservation after waiting `waited`.
    Resumed { waited: std::time::Duration },
}

/// What a run calls when it starts waiting for memory from a [`SharedBudget`] and when it resumes, never while holding the budget's lock. Two are equal when they are clones of one.
#[derive(Clone)]
pub struct MemoryWaitCallback(pub std::sync::Arc<dyn Fn(MemoryWait) + Send + Sync>);

impl std::fmt::Debug for MemoryWaitCallback {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MemoryWaitCallback")
    }
}

impl PartialEq for MemoryWaitCallback {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for MemoryWaitCallback {}

impl PartialEq for SharedBudget {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.pool, &other.pool)
    }
}

impl Eq for SharedBudget {}

impl SharedBudget {
    /// A budget of `bytes` for the process's loads to share. What the process holds now is measured as their shared overhead. Fails when what is left past it is less than one table's 64 MiB and one DuckDB target's least share (a `memory_limit` of 256MB, and what DuckDB holds past it), or when the process's memory can't be read.
    pub fn new(bytes: u64) -> Result<SharedBudget, String> {
        crate::memory_budget::_helpers::reservations::shared_budget(
            (bytes, None),
            crate::memory_budget::_helpers::reservations::held_now,
        )
    }

    /// The budget [`default_budget`](crate::memory_budget::main::default_budget::default_budget) gives, shared; `None` when the OS gives no memory limit. Fails as `default_budget` and [`SharedBudget::new`] do.
    pub fn detected() -> Result<Option<SharedBudget>, String> {
        let Some(limit) = crate::memory_budget::_helpers::limit::memory_limit()? else {
            return Ok(None);
        };
        let bytes = crate::memory_budget::_helpers::plan_budget::detected_share(limit);
        crate::memory_budget::_helpers::reservations::shared_budget(
            (bytes, Some(limit)),
            crate::memory_budget::_helpers::reservations::held_now,
        )
        .map(Some)
    }

    /// The budget's accounts now.
    pub fn snapshot(&self) -> SharedBudgetSnapshot {
        let state = *self
            .pool
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        SharedBudgetSnapshot {
            bytes: self.pool.bytes,
            overhead: state.overhead,
            reserved: state.reserved,
            peak_reserved: state.peak_reserved,
            peak_committed: state.peak_committed,
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        let mut state = self
            .shared
            .pool
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.reserved = state.reserved.saturating_sub(self.bytes);
        if state.reserved == 0 {
            state.stale = true;
        }
        drop(state);
        self.shared.pool.freed.notify_all();
    }
}

/// A load's watch over its memory: the budget, the tables loading and what each holds, the bridge processes counted with the process, and how close to the budget it is.
#[derive(Debug)]
pub struct MemoryGuard {
    pub budget: MemoryBudget,
    pub tables: std::sync::Mutex<Vec<std::sync::Arc<TableWatch>>>,
    /// The process ids of the MotherDuck bridges, whose memory counts too.
    pub children: std::sync::Mutex<Vec<u32>>,
    /// At or past [`HOLD_PERCENT`](crate::memory_budget::constants::HOLD_PERCENT) of the budget at the last reading: no table starts, and pieces are cut smaller.
    pub holding: std::sync::atomic::AtomicBool,
    /// Wakes what waits for `holding` to end.
    pub released: tokio::sync::Notify,
    /// The most the process (and its bridges) held at a reading.
    pub peak: std::sync::atomic::AtomicU64,
    /// Why the watchdog stopped the whole run, once it did (see [`RUN_STOP_PERCENT`](crate::memory_budget::constants::RUN_STOP_PERCENT)).
    pub run_stop: std::sync::Mutex<Option<String>>,
    /// Cancelled when the watchdog stops the whole run.
    pub run_stopped: tokio_util::sync::CancellationToken,
    /// The load reserves from a [`SharedBudget`], whose watchdog reads it with the other loads: its stop doesn't mark the process stopped, and its messages name the shared budget.
    pub(crate) shared: bool,
}

/// One loading table, as the watchdog sees it.
#[derive(Debug)]
pub struct TableWatch {
    /// The table as its outcome names it.
    pub name: String,
    /// The bytes the table holds itself: its batch being written and its open commit.
    pub held: std::sync::atomic::AtomicU64,
    /// Each of its DuckDB connections' interrupt: a message stops the statement running on it.
    pub interrupts: std::sync::Mutex<Vec<std::sync::mpsc::Sender<()>>>,
    /// Why the watchdog stopped it, once it did.
    pub tripped: std::sync::Mutex<Option<String>>,
}

/// The table the running task loads, with its run's guard.
#[derive(Debug, Clone)]
pub struct WatchedTable {
    pub guard: std::sync::Arc<MemoryGuard>,
    pub table: std::sync::Arc<TableWatch>,
}

/// A helper process whose memory a guard counts with SQLLoad's, until this is dropped.
#[derive(Debug)]
pub struct WatchedChild {
    pub guard: std::sync::Arc<MemoryGuard>,
    pub pid: u32,
}

impl Drop for WatchedChild {
    fn drop(&mut self) {
        let mut children = self
            .guard
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(index) = children.iter().position(|pid| *pid == self.pid) {
            children.swap_remove(index);
        }
    }
}
