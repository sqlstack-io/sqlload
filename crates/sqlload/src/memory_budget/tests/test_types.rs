use crate::memory_budget::models::{BudgetOrigin, LimitOrigin, MemoryLimit, MemorySetting};

pub(crate) struct PlanBudgetTestCase {
    pub(crate) description: &'static str,
    pub(crate) set: Option<(u64, BudgetOrigin)>,
    pub(crate) limit: Option<(u64, LimitOrigin)>,
    pub(crate) overhead: u64,
    pub(crate) duckdb: usize,
    pub(crate) concurrency: usize,
    pub(crate) cores: u64,
    /// The DuckDB share's bytes, `memory_limit`, threads and commit bytes; `None` without one.
    pub(crate) expected_duckdb: Option<(u64, u64, u64, u64)>,
    /// Each table's share and how many load at once.
    pub(crate) expected_tables: (u64, usize),
    /// `plan`'s `memory` line, or why the plan fails.
    pub(crate) expected_line: Result<&'static str, &'static str>,
}

pub(crate) struct CgroupLimitTestCase {
    pub(crate) description: &'static str,
    /// `/proc/self/cgroup` as read.
    pub(crate) groups: &'static str,
    /// Each folder under the cgroup root with its `memory.max`.
    pub(crate) limits: &'static [(&'static str, &'static str)],
    pub(crate) expected_limit: Option<u64>,
}

pub(crate) struct LowerLimitTestCase {
    pub(crate) description: &'static str,
    /// A cgroup's or job object's limit.
    pub(crate) limit: Option<(u64, LimitOrigin)>,
    /// The machine's memory.
    pub(crate) physical: Option<u64>,
    pub(crate) expected_limit: Option<(u64, LimitOrigin)>,
}

/// Watchdog readings, each a percent of the budget and whether a table stopped at 90% is still ending, and the reading at which the run stops.
pub(crate) struct RunStopTestCase {
    pub(crate) description: &'static str,
    pub(crate) readings: Vec<(u128, bool)>,
    pub(crate) expected_stop: Option<usize>,
}

/// A `memory_limit` as written, or as DuckDB's `current_setting('memory_limit')` prints it, and the setting read from it.
pub(crate) struct MemorySettingTestCase {
    pub(crate) description: &'static str,
    pub(crate) text: &'static str,
    pub(crate) expected_setting: Result<crate::memory_budget::models::MemorySetting, &'static str>,
}

/// Helper processes a guard watches, the first `dropped` of them ended, and the ids it still counts.
pub(crate) struct WatchedChildTestCase {
    pub(crate) description: &'static str,
    pub(crate) pids: &'static [u32],
    pub(crate) dropped: usize,
    pub(crate) expected_counted: &'static [u32],
}

/// A run reserving from a shared budget of 1 GiB with no overhead, after other runs reserved, each as its DuckDB targets, concurrency and tables to load.
pub(crate) struct ReserveTestCase {
    pub(crate) description: &'static str,
    pub(crate) before: &'static [(usize, usize, usize)],
    pub(crate) run: (usize, usize, usize),
    /// Each table's share, how many load at once, and what the run reserves.
    pub(crate) expected_plan: (u64, usize, u64),
}

/// A run holding all of a shared budget of 1 GiB, as one table at concurrency 1, and a second run reserving after it, as its DuckDB targets, concurrency and tables.
pub(crate) struct WaitTestCase {
    pub(crate) description: &'static str,
    pub(crate) second: (usize, usize, usize),
    /// What happens, in order: what the second run hears, and what it holds.
    pub(crate) expected_trace: &'static [&'static str],
}

/// A run holding all of a shared budget of 1 GiB that ends by `end` once a second run waits for it.
pub(crate) struct ReleaseTestCase {
    pub(crate) description: &'static str,
    /// How the holding run ends: an error it returns, or a panic.
    pub(crate) end: fn() -> Result<(), String>,
    pub(crate) expected_trace: &'static [&'static str],
}

/// A run with `duckdb` DuckDB targets reserving from a shared budget of 1 GiB with no overhead, with `others` runs of one table at concurrency 1 holding all of it, or none.
pub(crate) struct ImpossibleTestCase {
    pub(crate) description: &'static str,
    pub(crate) duckdb: usize,
    pub(crate) others: usize,
    /// Why it fails, and whether it ever said it waits.
    pub(crate) expected_failure: (Result<(), &'static str>, bool),
}

/// A run setting its own budget, or not, reserving from a shared budget of 1 GiB with no overhead, as one of 4 tables at concurrency 4.
pub(crate) struct ConflictTestCase {
    pub(crate) description: &'static str,
    pub(crate) set: Option<(MemorySetting, BudgetOrigin)>,
    /// Why the plan fails, or the plan's memory line, and what is reserved for the run.
    pub(crate) expected_memory: (Option<&'static str>, Option<&'static str>, u64),
}

/// Steps on a shared budget of 1 GiB past an overhead, each releasing the reservations of the steps it names (by index), then reserving for a run of that many tables at concurrency 4, with the overhead measured at it set first.
pub(crate) struct StepsTestCase {
    pub(crate) description: &'static str,
    pub(crate) steps: &'static [(&'static [usize], Option<usize>, u64)],
    /// After each step: how many times the overhead was measured, and the snapshot's overhead, reserved, peak reserved and peak committed.
    pub(crate) expected_readings: &'static [(usize, u64, u64, u64, u64)],
}

/// A run reserving alone from a shared budget of `budget` bytes with no overhead, with a DuckDB or MotherDuck target for each of `opened` (the most it may hold as opened, 0 when not opened yet), at most `cap` (its project's `memory_limit`).
pub(crate) struct CappedTestCase {
    pub(crate) description: &'static str,
    pub(crate) budget: u64,
    pub(crate) opened: &'static [u64],
    pub(crate) cap: Option<u64>,
    /// Its concurrency and the tables it loads.
    pub(crate) run: (usize, usize),
    /// Each table's share, how many load at once and what it reserves; or why it, and plan, fail.
    pub(crate) expected_plan: Result<(u64, usize, u64), &'static str>,
}

/// A load of one row through the library into a DuckDB file, which opens at DuckDB's own `memory_limit`, sharing a budget.
pub(crate) struct LibraryLoadTestCase {
    pub(crate) description: &'static str,
    /// The shared budget past what the process holds, and the project's `memory_limit` when it sets one.
    pub(crate) budget: (u64, Option<u64>),
    /// The rows it loads, or a phrase of why its plan fails.
    pub(crate) expected_outcome: Result<u64, &'static str>,
    /// Whether the most reserved at once stays within the cap or the budget, and whether DuckDB's `memory_limit` while it loads is the reserved share's.
    pub(crate) expected_held: (bool, bool),
}

/// Two runs sharing a budget of 1000 bytes, each with one table holding `held` bytes, and the watchdog's readings of the process.
pub(crate) struct SharedWatchTestCase {
    pub(crate) description: &'static str,
    pub(crate) held: (u64, u64),
    /// Each run's one table's share of its plan.
    pub(crate) shares: (u64, u64),
    pub(crate) readings: Vec<u64>,
    /// For each run after the last reading: whether no table starts, whether its table stopped, and whether the run stopped.
    pub(crate) expected_runs: [(bool, bool, bool); 2],
    /// Phrases every reason a table or run stopped for says.
    pub(crate) expected_phrases: &'static [&'static str],
}

/// A run waiting for a shared budget of 1 GiB past an overhead of 100 MiB that another run holds, whose overhead measures `remeasured` once the other releases.
pub(crate) struct RemeasureTestCase {
    pub(crate) description: &'static str,
    pub(crate) remeasured: u64,
    pub(crate) expected_trace: &'static [&'static str],
}

/// A run, as its DuckDB targets, concurrency and tables, waiting for a shared budget of 1 GiB another run holds, whose callback reads the budget's snapshot.
pub(crate) struct CallbackSnapshotTestCase {
    pub(crate) description: &'static str,
    pub(crate) second: (usize, usize, usize),
    pub(crate) expected_trace: &'static [&'static str],
}

/// A load through the library waiting for a shared budget another load holds, dropped as it waits, with the runtime it ran on.
pub(crate) struct CancelledLoadTestCase {
    pub(crate) description: &'static str,
    /// How the second load, with its project's text and options, stops once its receiver says it waits for memory, and why it ended.
    pub(crate) second: fn(
        &str,
        &crate::loader::models::PlanOptions,
        tokio::sync::oneshot::Receiver<()>,
    ) -> Result<String, String>,
    /// What happens, in order.
    pub(crate) expected_trace: &'static [&'static str],
}

/// A limit the OS sets and the budget a run takes of it when `memory_limit` is unset.
pub(crate) struct DetectedShareTestCase {
    pub(crate) description: &'static str,
    pub(crate) limit: (u64, LimitOrigin),
    pub(crate) expected_budget: u64,
}

/// `default_budget`'s budget and the detected shared budget's bytes, as read on this machine.
pub(crate) type DefaultBudgets = Result<(Option<u64>, Option<u64>), String>;

/// The limit this machine sets, read, and the default budgets taken of it, which must be its share of it.
pub(crate) struct DefaultBudgetTestCase {
    pub(crate) description: &'static str,
    pub(crate) budgets: fn() -> DefaultBudgets,
    pub(crate) expected_limit: fn() -> Result<Option<MemoryLimit>, String>,
}

/// Two loads of a CSV file of `rows` into DuckDB files, through the library, sharing a budget of the process's memory twice over and 2 GiB more, each at `concurrency`: the first held at its first commit until the second waits for memory or commits too.
pub(crate) struct SharedLoadsTestCase {
    pub(crate) description: &'static str,
    pub(crate) rows: (usize, usize),
    pub(crate) concurrency: usize,
    /// Each load's rows, and what the second heard as it reserved.
    pub(crate) expected_loads: ((i64, i64), &'static [&'static str]),
    /// The most reserved at once, in reservations of the first load's size.
    pub(crate) expected_peak_runs: u64,
}

/// A load sharing a budget whose plan fails before it loads.
pub(crate) struct RefusedLoadTestCase {
    pub(crate) description: &'static str,
    /// Lines at the top of its project, and lines added at its end.
    pub(crate) project: (&'static str, &'static str),
    pub(crate) memory_limit: Option<MemorySetting>,
    /// The budget past what the process holds now.
    pub(crate) budget: u64,
    pub(crate) expected_problem: &'static str,
}

/// A run reserving alone from a shared budget of `budget` bytes with no overhead, at concurrency 1 for one table, with a DuckDB target for each of `opened` (what it may hold as opened, 0 for one SQLLoad gives a share).
pub(crate) struct SettableShareTestCase {
    pub(crate) description: &'static str,
    pub(crate) budget: u64,
    pub(crate) opened: &'static [u64],
    /// The share each target SQLLoad gives one takes, which it sets on it.
    pub(crate) expected_share: u64,
}

/// Two runs sharing a budget of 1000 bytes, each with no table registered, whose plans reserve `reserved` bytes each, and the watchdog's readings of the process.
pub(crate) struct GraceWatchTestCase {
    pub(crate) description: &'static str,
    pub(crate) reserved: (u64, u64),
    pub(crate) readings: Vec<u64>,
    /// For each run after the last reading: whether it stopped.
    pub(crate) expected_stopped: [bool; 2],
}

/// A load of one row through the library into a caller's DuckDB connection, opened at `memory_limit` (as `SET memory_limit` takes it), sharing a budget of `budget` past what the process holds.
pub(crate) struct CallerLoadTestCase {
    pub(crate) description: &'static str,
    pub(crate) memory_limit: &'static str,
    pub(crate) budget: u64,
    /// What the load counts the caller's target at.
    pub(crate) expected_opened: u64,
    /// The rows it loads, or a phrase of why its plan fails.
    pub(crate) expected_outcome: Result<u64, &'static str>,
}

/// Two loads sharing a budget, run at once through the same DuckDB destination, each held at its first commit until the case lets it go, the first let go first.
pub(crate) struct SameDestinationTestCase {
    pub(crate) description: &'static str,
    /// DuckDB's `memory_limit` before the loads, while both load, once the first is done, and once both are, each named as what it equals: `its own` (before the loads), `one share` or `both shares`; else as DuckDB prints it.
    pub(crate) expected_limits: [&'static str; 4],
    /// The rows each load loads.
    pub(crate) expected_rows: (u64, u64),
}

/// A shared load, then an unshared one, through the same DuckDB destination, opened at a checkpoint threshold of `threshold`.
pub(crate) struct AfterSharedTestCase {
    pub(crate) description: &'static str,
    pub(crate) threshold: &'static str,
    /// The rows each load loads, DuckDB's checkpoint threshold after both, and whether the unshared load's commits were checkpointed, leaving the write-ahead log empty.
    pub(crate) expected_outcome: ((u64, u64), &'static str, bool),
}
