use crate::column_types::models::{ColumnType, Warehouse};
use crate::load_naming::models::Compat;
use crate::project::models::{Contract, OnSchemaChange, Policy};

/// Where a desired column's type comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnOrigin {
    /// Pinned in the project or code.
    Pinned,
    /// Mapped from the source's own type (catalog or file schema).
    Source,
    /// Inferred from sampled values, which give an integer no declared width.
    Inferred,
    /// Typed by the query a caller's session reads the table by (`sql`), such as a model's rows: widening it needs `auto_widen`, as for an inferred column, but its integers keep their declared width.
    Queried,
    /// A `_sqlload_*` column SQLLoad adds.
    Metadata,
    /// A `constant_columns` entry: the same value in every row of this load.
    Constant,
}

/// A column the load wants the table to have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesiredColumn {
    pub name: String,
    pub column_type: ColumnType,
    pub origin: ColumnOrigin,
}

/// A column the live table has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveColumn {
    pub name: String,
    pub column_type: ColumnType,
    /// Digits after the second a live time or timestamp column holds, where the warehouse reports them.
    pub fraction_digits: Option<i64>,
    /// What in the table holds the column's type, which the warehouse can't then change in place: on ClickHouse, [`KEY_HOLDER`](crate::schema_plan::constants::KEY_HOLDER) for a sorting, primary, partition or sampling key, or the skip index or aggregating projection using it; `None` when nothing does.
    pub held_by: Option<String>,
}

/// The rules for one table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaRules {
    pub warehouse: Warehouse,
    pub contract: Contract,
    pub on_schema_change: OnSchemaChange,
    /// Inferred columns widen along the ladder (bool -> int -> decimal, timestamp_ntz -> timestamp_tz) instead of failing.
    pub auto_widen: bool,
    /// `infer_types = false`: a scalar column turning `text` changes type as `type_change_rebuild` allows, as a column pinned `text` would.
    pub infer_types: bool,
    pub type_change_rebuild: Policy,
    /// `--allow-type-change-rebuild` was given.
    pub rebuild_allowed: bool,
    /// Whose names the columns the load adds take: a table holding this compat's load id column is SQLLoad's.
    pub compat: Compat,
    /// The table is a `postgres_cdc` one, which `--reload` never rebuilds.
    pub cdc: bool,
    /// The target's `keep_existing_tables = true`: a table SQLLoad didn't create is kept as it is, as on a warehouse that keeps tables.
    pub keep_existing: bool,
    /// The source can read a column as a `native("...")` pin: a files, Python or sheet source, read by name; a warehouse or Postgres source reads only portable types.
    pub native_pins: bool,
}

/// One change to an existing table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChange {
    Add {
        column: DesiredColumn,
        sql_type: String,
    },
    /// Widen in place, such as a longer `VARCHAR`.
    Widen {
        column: String,
        from: ColumnType,
        to: ColumnType,
        sql_type: String,
    },
    /// Widening that rewrites the table (rebuild and swap).
    Rebuild {
        column: String,
        from: ColumnType,
        to: ColumnType,
        sql_type: String,
    },
    /// Leave a table object out of the table a full `replace` builds, as the model no longer has a column.
    Remove(Removal),
    /// Build the table a full `replace` builds with the sink's own `key` (`order_by`, `partition_by` or `primary_key`), `to`, instead of the table's `from`, which uses a column the model no longer has.
    Rekey {
        key: TableKey,
        from: String,
        to: String,
    },
}

impl ColumnChange {
    /// The table object the change leaves out of a full `replace`'s build table, for a [`Remove`](Self::Remove).
    pub fn removal(&self) -> Option<&Removal> {
        match self {
            Self::Remove(removal) => Some(removal),
            _ => None,
        }
    }
}

/// A table object a full `replace` leaves out of the table it builds, or builds anew without a column the model no longer has (`column`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Removal {
    Column(String),
    /// A skip index whose expression uses `column`.
    Index {
        name: String,
        column: String,
    },
    /// A projection sorted or grouped first by `column`, or whose `expression` uses it in a way SQLLoad doesn't rewrite.
    Projection {
        name: String,
        column: String,
        expression: bool,
    },
    /// A projection that only lists `column`, built anew as `query`.
    RebuiltProjection {
        name: String,
        column: String,
        query: String,
    },
}

/// One of a table's keys a sink can set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableKey {
    Sort,
    Partition,
    Primary,
}

impl TableKey {
    /// The key as a refusal names it.
    pub fn label(self) -> &'static str {
        match self {
            Self::Sort => "sort key",
            Self::Partition => "partition key",
            Self::Primary => "primary key",
        }
    }

    /// The sink setting that sets it.
    pub fn setting(self) -> &'static str {
        match self {
            Self::Sort => "order_by",
            Self::Partition => "partition_by",
            Self::Primary => "primary_key",
        }
    }
}

impl std::fmt::Display for Removal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Column(column) => write!(formatter, "drop column  {column}"),
            Self::Index { name, column } => {
                write!(formatter, "drop index  {name}  (on {column})")
            }
            Self::Projection {
                name,
                column,
                expression: false,
            } => write!(formatter, "drop projection  {name}  (sorted by {column})"),
            Self::Projection {
                name,
                column,
                expression: true,
            } => write!(
                formatter,
                "drop projection  {name}  (its query uses {column} in an expression SQLLoad doesn't rewrite)"
            ),
            Self::RebuiltProjection { name, column, .. } => {
                write!(formatter, "rebuild projection  {name}  (without {column})")
            }
        }
    }
}

impl std::fmt::Display for ColumnChange {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Add { column, sql_type } => write!(
                formatter,
                "add column  {} {} -> {sql_type}",
                column.name, column.column_type
            ),
            Self::Widen {
                column,
                from,
                to,
                sql_type,
            } => write!(
                formatter,
                "widen  {column} {from} -> {to} ({sql_type})  in place"
            ),
            Self::Rebuild {
                column,
                from,
                to,
                sql_type,
            } => write!(formatter, "rebuild  {column} {from} -> {to} ({sql_type})"),
            Self::Remove(removal) => write!(formatter, "{removal}"),
            Self::Rekey { key, from, to } => {
                write!(formatter, "new {}  {to}  (was {from})", key.label())
            }
        }
    }
}

/// What happens to the table before data is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableAction {
    Create,
    /// Rebuild the existing table from the source with the current columns (`--reload`).
    Recreate,
    Alter(Vec<ColumnChange>),
    Unchanged,
}

impl TableAction {
    /// One line per change; `create` or `unchanged` otherwise.
    pub fn summary(&self) -> Vec<String> {
        match self {
            Self::Create => vec!["create".to_owned()],
            Self::Recreate => vec!["recreate".to_owned()],
            Self::Unchanged => vec!["unchanged".to_owned()],
            Self::Alter(changes) => changes.iter().map(ToString::to_string).collect(),
        }
    }
}

/// Why a table cannot load as planned, and how to let it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blocked {
    pub reasons: Vec<String>,
    /// A command-line flag that unblocks it, when one exists.
    pub fix_flag: Option<&'static str>,
}

impl SchemaPlan {
    /// Whether the plan writes column `name`, ignoring case.
    pub fn writes(&self, name: &str) -> bool {
        self.write_columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(name))
    }
}

impl Blocked {
    /// The reasons as one error, naming the flag that allows the table rebuild where one does.
    pub fn message(&self) -> String {
        let reasons = self.reasons.join("; ");
        match self.fix_flag {
            Some(flag) => format!("{reasons}; pass {flag} to allow the table rebuild"),
            None => reasons,
        }
    }
}

/// The decision for one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaPlan {
    pub action: TableAction,
    /// The columns each loaded row carries, in table order.
    pub write_columns: Vec<DesiredColumn>,
    /// Each written column of 64-bit integers the plan lets load as they are into its narrower live column (integers inferred from sampled values into a `smallint` or `int32`, an `int` pin into an `int32`), with that column and whether `auto_widen` would widen it (an inferred column of a table SQLLoad may alter): SQLLoad checks their values at insert.
    pub narrowed: Vec<(String, LiveColumn, bool)>,
    pub warnings: Vec<String>,
    pub blocked: Option<Blocked>,
}
