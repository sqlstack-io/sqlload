//! The pieces of the plan's lines.

use crate::files_source::models::MissingPartition;
use crate::load_events::models::PhaseTiming;
use crate::loader::models::TablePlan;

/// A table's line under its source: its name, its write strategy and key, where its read starts (empty when it reads everything), and its child lines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRow {
    pub name: String,
    pub action: String,
    pub reads: String,
    pub details: Vec<PlanDetail>,
}

/// A source's line in `Loads`, and its tables' rows, sorted by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceGroup {
    pub line: String,
    pub rows: Vec<TableRow>,
}

/// Skipped tables that share a reason, as `up to date` and `estimates (3 files)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedGroup {
    pub reason: String,
    pub tables: Vec<String>,
}

/// A table `load` loads, as the loader worked it out for `-v`: its plan, its name as it lands, its item with the details a plan of several tables shows (its action the write strategy in full), and where its read starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedTable<'a> {
    pub table: &'a TablePlan,
    pub name: String,
    pub item: PlanItem,
    pub reads: Option<String>,
}

/// What the default plan is printed from: the plan's sections as `-v` shows them, its tables to load, and its `Errors` and `Warnings` lines, which it prints as `-v` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanParts<'a> {
    pub view: &'a PlanView,
    pub tables: Vec<LoadedTable<'a>>,
    pub problems: Vec<String>,
}

/// One entry of a plan section: an object, a table load or a finding, with its labelled details.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PlanItem {
    pub name: String,
    /// What happens to it, printed after the name; empty for findings.
    pub action: String,
    pub details: Vec<PlanDetail>,
}

/// One line under a plan item: a short label (empty for a plain line) and its text, which may span lines.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PlanDetail {
    pub label: String,
    pub text: String,
}

/// A plan in sections, as `plan` prints it and `plan --json` writes it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct PlanView {
    /// Whether every selected table can load.
    pub ok: bool,
    /// Whether the plan failed only in ways a rerun may get past, such as a source that could not be reached.
    pub retryable: bool,
    /// The counts after `Plan ready`, nonzero clauses only.
    pub summary: String,
    pub selected: usize,
    /// `plan`'s `to` lines: each destination the tables load into, as `Snowflake analytics`.
    #[serde(skip)]
    pub destinations: Vec<String>,
    pub objects: Vec<PlanItem>,
    pub loads: Vec<PlanItem>,
    pub skipped: Vec<PlanItem>,
    pub errors: Vec<PlanItem>,
    pub warnings: Vec<PlanItem>,
    /// Each table to load whose declared columns the data lacks, which load as NULL; left out when there is none. A Python table's are known only once it loads.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing_columns: Vec<MissingColumns>,
    /// Each table to load whose `delete_insert` range holds partitions the table has rows of and the folder no files of, with every such partition; left out when there is none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing_partitions: Vec<MissingPartitions>,
    /// How long each connection and discovery took before the plan.
    pub phases: Vec<PhaseTiming>,
    /// The run's memory budget and how it is shared.
    pub memory: Option<String>,
    /// Whether `plan` shows `memory` without `-v`: it asks for something.
    #[serde(skip)]
    pub memory_asks: bool,
}

/// A table's partitions in its `delete_insert` range that it holds rows of and its folder holds no files of, as `plan --json` lists them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MissingPartitions {
    /// The table, named as a load's result names it.
    pub table: String,
    /// The partition cursor.
    pub column: String,
    /// Whether the load deletes their rows (`on_missing_partitions = "delete"`) or keeps them.
    pub deleted: bool,
    pub partitions: Vec<MissingPartition>,
}

/// A table's declared columns that the data lacks, as `plan --json` lists them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MissingColumns {
    /// The table, named as a load's result names it.
    pub table: String,
    /// The columns, as `columns` names them.
    pub columns: Vec<String>,
}
