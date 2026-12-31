use crate::column_types::models::{ColumnType, Warehouse};
use crate::project::models::{Contract, OnSchemaChange, Policy};
use crate::schema_plan::constants::KEY_HOLDER;
use crate::schema_plan::main::plan_schema::plan_schema;
use crate::schema_plan::models::{Blocked, LiveColumn, SchemaRules};
use crate::schema_plan::tests::helpers::{
    adopting_rules, clickhouse_rules, constant, inferred, live, metadata, pinned, postgres_rules,
    queried, snowflake_rules, source,
};
use crate::schema_plan::tests::test_types::{
    NarrowedTestCase, PlanSchemaTestCase, WrittenIntegersTestCase,
};

const DECIMAL: ColumnType = ColumnType::Decimal {
    precision: 18,
    scale: 2,
};

/// A Snowflake `NUMBER(38,0)`, as a model's integer column reaches a sink.
const WIDE_INT: ColumnType = ColumnType::Decimal {
    precision: 38,
    scale: 0,
};

/// The narrowest two-place decimal that holds every `int`.
const HOLDS_INT: ColumnType = ColumnType::Decimal {
    precision: 21,
    scale: 2,
};

#[test]
fn given_desired_and_live_columns_when_planning_then_changes_follow_the_policies() {
    let test_cases = [
        PlanSchemaTestCase {
            description: "a missing table is created with every column",
            desired: vec![
                source("id", ColumnType::Int),
                source("name", ColumnType::Text),
            ],
            live: None,
            rules: snowflake_rules(),
            expected_action: &["create"],
            expected_written: &["id", "name"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a matching table is unchanged, matching names case-insensitively",
            desired: vec![source("id", ColumnType::Int)],
            live: Some(vec![
                live("ID", ColumnType::Int),
                live("EXTRA", ColumnType::Date),
            ]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a new source column is added",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
            ],
            live: Some(vec![live("ID", ColumnType::Int)]),
            rules: snowflake_rules(),
            expected_action: &["add column  tier int -> NUMBER(38,0)"],
            expected_written: &["id", "tier"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = ignore drops the new column with a warning",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
            ],
            live: Some(vec![live("ID", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Ignore,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = fail blocks the table",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
            ],
            live: Some(vec![live("ID", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Fail,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "on_schema_change = \"fail\"",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pinned column is added even when new fields are ignored",
            desired: vec![pinned("amount", DECIMAL)],
            live: Some(vec![]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Ignore,
                ..snowflake_rules()
            },
            expected_action: &["add column  amount decimal(18,2) -> NUMBER(18,2)"],
            expected_written: &["amount"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a longer varchar widens in place",
            desired: vec![source("name", ColumnType::Varchar(128))],
            live: Some(vec![live("NAME", ColumnType::Varchar(64))]),
            rules: snowflake_rules(),
            expected_action: &["widen  NAME varchar(64) -> varchar(128) (VARCHAR(128))  in place"],
            expected_written: &["name"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a rebuild waits for confirmation by default",
            desired: vec![pinned("amount", HOLDS_INT)],
            live: Some(vec![live("AMOUNT", ColumnType::Int)]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "needs a table rebuild (type_change_rebuild = \"require_confirmation\"); pass --allow-type-change-rebuild to allow the table rebuild",
            expected_fix_flag: Some("--allow-type-change-rebuild"),
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "the flag confirms a rebuild",
            desired: vec![pinned("amount", HOLDS_INT)],
            live: Some(vec![live("AMOUNT", ColumnType::Int)]),
            rules: SchemaRules {
                rebuild_allowed: true,
                ..snowflake_rules()
            },
            expected_action: &["rebuild  AMOUNT int -> decimal(21,2) (NUMBER(21,2))"],
            expected_written: &["amount"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "deny blocks a rebuild even with the flag",
            desired: vec![pinned("amount", HOLDS_INT)],
            live: Some(vec![live("AMOUNT", ColumnType::Int)]),
            rules: SchemaRules {
                type_change_rebuild: Policy::Deny,
                rebuild_allowed: true,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "type_change_rebuild = \"deny\"",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a rebuild awaiting confirmation beside a column no flag can fix names no flag",
            desired: vec![
                pinned("amount", HOLDS_INT),
                pinned(
                    "total",
                    ColumnType::Decimal {
                        precision: 8,
                        scale: 2,
                    },
                ),
            ],
            live: Some(vec![
                live("AMOUNT", ColumnType::Int),
                live(
                    "TOTAL",
                    ColumnType::Decimal {
                        precision: 12,
                        scale: 2,
                    },
                ),
            ]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "needs a table rebuild (type_change_rebuild = \"require_confirmation\"); TOTAL is decimal(12,2) in the table but pinned as decimal(8,2)",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pin narrower than the table's decimal is refused, naming both types",
            desired: vec![pinned(
                "total",
                ColumnType::Decimal {
                    precision: 8,
                    scale: 2,
                },
            )],
            live: Some(vec![live(
                "total",
                ColumnType::Decimal {
                    precision: 12,
                    scale: 2,
                },
            )]),
            rules: SchemaRules {
                warehouse: Warehouse::DuckDb,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "total is decimal(12,2) in the table but pinned as decimal(8,2)",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pin narrower than the table's varchar is refused",
            desired: vec![pinned("name", ColumnType::Varchar(32))],
            live: Some(vec![live("NAME", ColumnType::Varchar(64))]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "NAME is varchar(64) in the table but pinned as varchar(32)",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pin the warehouse stores as the table's type loads (smallint is a 38-digit integer on Snowflake)",
            desired: vec![pinned("tier", ColumnType::SmallInt)],
            live: Some(vec![live("TIER", ColumnType::Int)]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &["tier"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a narrower type the source reports, not pinned, loads into the wider column",
            desired: vec![inferred(
                "total",
                ColumnType::Decimal {
                    precision: 8,
                    scale: 2,
                },
            )],
            live: Some(vec![live(
                "total",
                ColumnType::Decimal {
                    precision: 12,
                    scale: 2,
                },
            )]),
            rules: SchemaRules {
                warehouse: Warehouse::DuckDb,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["total"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a narrower pin on Postgres, which never rebuilds a table, names altering the column, not --reload",
            desired: vec![pinned(
                "total",
                ColumnType::Decimal {
                    precision: 8,
                    scale: 2,
                },
            )],
            live: Some(vec![
                live(
                    "total",
                    ColumnType::Decimal {
                        precision: 12,
                        scale: 2,
                    },
                ),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "pin the table's type (columns = { total = \"decimal(12,2)\" }), or alter the column to the pinned type yourself",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a narrower pin on a postgres_cdc table, which --reload never rebuilds, names altering the column",
            desired: vec![pinned("name", ColumnType::Varchar(32))],
            live: Some(vec![live("NAME", ColumnType::Varchar(64))]),
            rules: SchemaRules {
                cdc: true,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "pin the table's type (columns = { name = \"varchar(64)\" }), or alter the column to the pinned type yourself",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a narrower pin on Parquet files names the existing files",
            desired: vec![pinned(
                "total",
                ColumnType::Decimal {
                    precision: 8,
                    scale: 2,
                },
            )],
            live: Some(vec![live(
                "total",
                ColumnType::Decimal {
                    precision: 12,
                    scale: 2,
                },
            )]),
            rules: SchemaRules {
                warehouse: Warehouse::Parquet,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "total is decimal(12,2) in the existing files but pinned as decimal(8,2), and a load never narrows a column; pin the files' type (columns = { total = \"decimal(12,2)\" }), or rewrite every file at the pinned type with --reload (--resnapshot for a postgres_cdc table)",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pin that would widen the column past itself is refused, naming the type that holds both",
            desired: vec![pinned("amount", DECIMAL)],
            live: Some(vec![
                live("amount", ColumnType::Int),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "amount is int in the table but pinned as decimal(18,2), which does not hold every int; pin decimal(21,2) to widen it (columns = { amount = \"decimal(21,2)\" })",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a ClickHouse key column a pin would widen is refused at plan, naming the MODIFY COLUMN that would fail",
            desired: vec![pinned("qty", WIDE_INT)],
            live: Some(vec![
                LiveColumn {
                    held_by: Some(KEY_HOLDER.to_owned()),
                    ..live("qty", ColumnType::Int)
                },
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "qty (int) is in one of the table's keys, and ClickHouse can't change the type of a column there, so MODIFY COLUMN `qty` Nullable(Decimal(38, 0)) would fail mid-load; pin the table's type (columns = { qty = \"int\" })",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pin past a ClickHouse key column's type is refused for the key, not with advice to pin a wider type",
            desired: vec![pinned("qty", DECIMAL)],
            live: Some(vec![
                LiveColumn {
                    held_by: Some(KEY_HOLDER.to_owned()),
                    ..live("qty", ColumnType::Int)
                },
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "qty (int) is in one of the table's keys, and ClickHouse can't change the type of a column there, so MODIFY COLUMN `qty` Nullable(Decimal(21, 2)) would fail mid-load; pin the table's type (columns = { qty = \"int\" })",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "the same widening of a ClickHouse column in no key runs in place",
            desired: vec![pinned("qty", WIDE_INT)],
            live: Some(vec![
                live("qty", ColumnType::Int),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: clickhouse_rules(),
            expected_action: &[
                "widen  qty int -> decimal(38,0) (Nullable(Decimal(38, 0)))  in place",
            ],
            expected_written: &["qty"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a pin that holds the column widens it to exactly the pin",
            desired: vec![pinned(
                "amount",
                ColumnType::Decimal {
                    precision: 21,
                    scale: 2,
                },
            )],
            live: Some(vec![
                live("amount", ColumnType::Int),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["widen  amount int -> decimal(21,2) (numeric(21,2))  in place"],
            expected_written: &["amount"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an inferred column refused for widening suggests the type that holds both",
            desired: vec![inferred("amount", DECIMAL)],
            live: Some(vec![
                live("amount", ColumnType::Int),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "pin the wider type to widen it, for example columns = { amount = \"decimal(21,2)\" }",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Snowflake varchar pin at the text length loads into the VARCHAR column it created",
            desired: vec![pinned("note", ColumnType::Varchar(16_777_216))],
            live: Some(vec![live("NOTE", ColumnType::Text)]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &["note"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an unrelated type change blocks with the pinning fix",
            desired: vec![source("code", ColumnType::Text)],
            live: Some(vec![live("CODE", ColumnType::Int)]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "CODE is int in the table but text in the source; pin a type the table can hold, for example columns = { code = \"int\" }",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "under infer_types = false an inferred column turning text is a type change that waits for rebuild confirmation, not a refusal",
            desired: vec![inferred("code", ColumnType::Text)],
            live: Some(vec![live("CODE", ColumnType::Int)]),
            rules: SchemaRules {
                infer_types: false,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "CODE int -> text needs a table rebuild (type_change_rebuild = \"require_confirmation\")",
            expected_fix_flag: Some("--allow-type-change-rebuild"),
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "under infer_types = false a confirmed rebuild turns the column text",
            desired: vec![inferred("code", ColumnType::Text)],
            live: Some(vec![live("CODE", ColumnType::Int)]),
            rules: SchemaRules {
                infer_types: false,
                rebuild_allowed: true,
                ..snowflake_rules()
            },
            expected_action: &["rebuild  CODE int -> text (VARCHAR)"],
            expected_written: &["code"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an inferred column that outgrows the table fails without auto_widen",
            desired: vec![inferred("amount", DECIMAL)],
            live: Some(vec![live("AMOUNT", ColumnType::Int)]),
            rules: SchemaRules {
                rebuild_allowed: true,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "AMOUNT is int in the table but decimal(18,2) in the source; pin the wider type to widen it, for example columns = { amount = \"decimal(21,2)\" }, or set auto_widen = true",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "auto_widen widens an inferred int to decimal and shows it",
            desired: vec![inferred("amount", DECIMAL)],
            live: Some(vec![live("AMOUNT", ColumnType::Int)]),
            rules: SchemaRules {
                auto_widen: true,
                rebuild_allowed: true,
                ..snowflake_rules()
            },
            expected_action: &["rebuild  AMOUNT int -> decimal(18,2) (NUMBER(21,2))"],
            expected_written: &["amount"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "auto_widen still waits for rebuild confirmation",
            desired: vec![inferred("amount", DECIMAL)],
            live: Some(vec![live("AMOUNT", ColumnType::Int)]),
            rules: SchemaRules {
                auto_widen: true,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "needs a table rebuild (type_change_rebuild = \"require_confirmation\")",
            expected_fix_flag: Some("--allow-type-change-rebuild"),
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "auto_widen widens an inferred timestamp_ntz to timestamp_tz",
            desired: vec![inferred("seen_at", ColumnType::TimestampTz)],
            live: Some(vec![live("SEEN_AT", ColumnType::TimestampNtz)]),
            rules: SchemaRules {
                auto_widen: true,
                rebuild_allowed: true,
                ..snowflake_rules()
            },
            expected_action: &["rebuild  SEEN_AT timestamp_ntz -> timestamp_tz (TIMESTAMP_TZ(9))"],
            expected_written: &["seen_at"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "auto_widen never widens to text",
            desired: vec![inferred("name", ColumnType::Varchar(128))],
            live: Some(vec![live("NAME", ColumnType::Varchar(64))]),
            rules: SchemaRules {
                auto_widen: true,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "auto_widen never widens to varchar(128)",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an enforced contract loads only declared columns",
            desired: vec![
                pinned("id", ColumnType::Int),
                source("other", ColumnType::Text),
            ],
            live: None,
            rules: SchemaRules {
                contract: Contract::Enforced,
                ..snowflake_rules()
            },
            expected_action: &["create"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "a type change in Parquet files is blocked, even a widening",
            desired: vec![source("qty", ColumnType::Int)],
            live: Some(vec![live("qty", ColumnType::SmallInt)]),
            rules: SchemaRules {
                warehouse: Warehouse::Parquet,
                ..snowflake_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "qty is smallint in the existing files but int in the source; existing files cannot be altered",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a new column in Parquet files is added to new files",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: SchemaRules {
                warehouse: Warehouse::Parquet,
                ..snowflake_rules()
            },
            expected_action: &["add column  tier text -> Utf8"],
            expected_written: &["id", "tier"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a native ClickHouse column a source can't read its type as is refused with the type to migrate it to, never a native pin that source would refuse",
            desired: vec![source("day", ColumnType::TimestampNtz)],
            live: Some(vec![live("day", ColumnType::Native("DateTime".to_owned()))]),
            rules: SchemaRules {
                native_pins: false,
                ..clickhouse_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "day is native(\"DateTime\") in the table but timestamp_ntz in the source; this source can't read a column as native(\"DateTime\"), so migrate the column to a type that holds timestamp_ntz, for example Nullable(DateTime64(6)), or exclude day",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "zoned timestamps into a DateTime64(3) column without a time zone are still refused",
            desired: vec![source("at", ColumnType::TimestampTz)],
            live: Some(vec![live(
                "at",
                ColumnType::Native("DateTime64(3)".to_owned()),
            )]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "at is native(\"DateTime64(3)\") in the table but timestamp_tz in the source",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "only ClickHouse's Date is checked: a native Date column elsewhere is still refused",
            desired: vec![source("day", ColumnType::Date)],
            live: Some(vec![live("day", ColumnType::Native("Date".to_owned()))]),
            rules: snowflake_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "day is native(\"Date\") in the table but date in the source",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a native ClickHouse column a files source can read its type as is refused with that native pin",
            desired: vec![source("day", ColumnType::TimestampNtz)],
            live: Some(vec![live("day", ColumnType::Native("DateTime".to_owned()))]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "day is native(\"DateTime\") in the table but timestamp_ntz in the source; pin a type the table can hold, for example columns = { day = \"native(\"DateTime\")\" }",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad did not create gets the source column it lacks, and loads narrower integers, shorter varchars and plain numeric (which refuse a value that does not fit)",
            desired: vec![
                source("id", ColumnType::Int),
                source("code", ColumnType::Text),
                source("amount", DECIMAL),
                source("extra", ColumnType::Date),
            ],
            live: Some(vec![
                live("id", ColumnType::SmallInt),
                live("code", ColumnType::Varchar(5)),
                live("amount", ColumnType::Native("numeric".to_owned())),
                live("note", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["add column  extra date -> date"],
            expected_written: &["id", "code", "amount", "extra"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad did not create refuses a column that would round values, fewer digits after the point",
            desired: vec![source("amount", DECIMAL)],
            live: Some(vec![live(
                "amount",
                ColumnType::Decimal {
                    precision: 18,
                    scale: 1,
                },
            )]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "amount is decimal(18,1) in the table, which SQLLoad did not create and does not alter, and decimal(18,2) values would not all load exactly there",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad did not create refuses a decimal into an integer column, which would round it",
            desired: vec![source("amount", DECIMAL)],
            live: Some(vec![live("amount", ColumnType::Int)]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "amount is int in the table",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad did not create refuses a column whose name matches only when case is ignored",
            desired: vec![source("OrderId", ColumnType::Int)],
            live: Some(vec![live("orderid", ColumnType::Int)]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "OrderId matches the table's column orderid only when case is ignored",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table with columns differing only in case loads into the one of exactly the stored name",
            desired: vec![source("id", ColumnType::Int)],
            live: Some(vec![
                live("Id", ColumnType::Text),
                live("id", ColumnType::Int),
            ]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad created (it has _sqlload_load_id) is widened as on any warehouse",
            desired: vec![source("amount", DECIMAL)],
            live: Some(vec![
                live("amount", ColumnType::Int),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["widen  amount int -> decimal(18,2) (numeric(21,2))  in place"],
            expected_written: &["amount"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an enforced contract keeps a constant column, which is declared, and drops an undeclared source column",
            desired: vec![
                pinned("id", ColumnType::Int),
                source("extra", ColumnType::Date),
                constant("tenant_id", ColumnType::Text),
            ],
            live: None,
            rules: SchemaRules {
                contract: Contract::Enforced,
                ..snowflake_rules()
            },
            expected_action: &["create"],
            expected_written: &["id", "tenant_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "an enforced contract adds a constant column the live table lacks",
            desired: vec![
                pinned("id", ColumnType::Int),
                constant("tenant_id", ColumnType::Text),
            ],
            live: Some(vec![live("ID", ColumnType::Int)]),
            rules: SchemaRules {
                contract: Contract::Enforced,
                ..snowflake_rules()
            },
            expected_action: &["add column  tenant_id text -> VARCHAR"],
            expected_written: &["id", "tenant_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = fail still adds a constant column, which is configured rather than a new field",
            desired: vec![
                source("id", ColumnType::Int),
                constant("tenant_id", ColumnType::Int),
            ],
            live: Some(vec![live("ID", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Fail,
                ..snowflake_rules()
            },
            expected_action: &["add column  tenant_id int -> NUMBER(38,0)"],
            expected_written: &["id", "tenant_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = ignore still adds and loads a constant column",
            desired: vec![
                source("id", ColumnType::Int),
                constant("tenant_id", ColumnType::Text),
            ],
            live: Some(vec![live("ID", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Ignore,
                ..snowflake_rules()
            },
            expected_action: &["add column  tenant_id text -> VARCHAR"],
            expected_written: &["id", "tenant_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad did not create that lacks a constant column gets it added, as a table SQLLoad created does",
            desired: vec![
                source("id", ColumnType::Int),
                constant("tenant_id", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: postgres_rules(),
            expected_action: &["add column  tenant_id text -> text"],
            expected_written: &["id", "tenant_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "under keep_existing_tables a table SQLLoad did not create that lacks a constant column fails, rather than load rows that cannot be told apart",
            desired: vec![
                source("id", ColumnType::Int),
                constant("tenant_id", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: adopting_rules(Warehouse::Postgres),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "tenant_id is not in the table, which SQLLoad did not create and does not alter; add it to the table, or remove it from constant_columns",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Postgres table SQLLoad did not create that has the constant column loads into it",
            desired: vec![
                source("id", ColumnType::Int),
                constant("tenant_id", ColumnType::Text),
            ],
            live: Some(vec![
                live("id", ColumnType::Int),
                live("tenant_id", ColumnType::Text),
            ]),
            rules: postgres_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id", "tenant_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a DuckDB table SQLLoad didn't create loads its matching columns, adds no column and no _sqlload_* column, and keeps its extra columns",
            desired: vec![
                source("id", ColumnType::Int),
                source("name", ColumnType::Text),
                source("tier", ColumnType::Int),
                metadata("_sqlload_load_id", ColumnType::Text),
                metadata("_sqlload_loaded_at", ColumnType::TimestampTz),
            ],
            live: Some(vec![
                live("id", ColumnType::Int),
                live("name", ColumnType::Text),
                live("note", ColumnType::Text),
            ]),
            rules: adopting_rules(Warehouse::DuckDb),
            expected_action: &["unchanged"],
            expected_written: &["id", "name"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "a DuckDB column that would need widening is refused by name, with the table's type and the incoming one",
            desired: vec![source("id", ColumnType::Int), source("amount", DECIMAL)],
            live: Some(vec![
                live("id", ColumnType::Int),
                live("amount", ColumnType::Int),
            ]),
            rules: adopting_rules(Warehouse::DuckDb),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "amount is int in the table, which SQLLoad did not create and does not alter, and decimal(18,2) values would not all load exactly there; change the column's type, or exclude it",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a DuckDB column narrower than the source, which an owned table would widen, is refused rather than widened",
            desired: vec![source("qty", ColumnType::Int)],
            live: Some(vec![live("qty", ColumnType::SmallInt)]),
            rules: adopting_rules(Warehouse::DuckDb),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "qty is smallint in the table, which SQLLoad did not create and does not alter, and int values would not all load exactly there",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a Snowflake column that would need a rebuild is refused, not rebuilt, even with --allow-type-change-rebuild",
            desired: vec![source("code", ColumnType::Text)],
            live: Some(vec![live("CODE", ColumnType::Int)]),
            rules: SchemaRules {
                rebuild_allowed: true,
                ..adopting_rules(Warehouse::Snowflake)
            },
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "CODE is int in the table, which SQLLoad did not create and does not alter, and text values would not all load exactly there",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a DuckDB table SQLLoad created (it has _sqlload_load_id) gets its new column as without the switch",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
                metadata("_sqlload_load_id", ColumnType::Text),
            ],
            live: Some(vec![
                live("id", ColumnType::Int),
                live("_sqlload_load_id", ColumnType::Text),
            ]),
            rules: adopting_rules(Warehouse::DuckDb),
            expected_action: &["add column  tier int -> BIGINT"],
            expected_written: &["id", "tier", "_sqlload_load_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "without the switch, a DuckDB table SQLLoad didn't create is altered as before",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
                metadata("_sqlload_load_id", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: SchemaRules {
                warehouse: Warehouse::DuckDb,
                ..snowflake_rules()
            },
            expected_action: &[
                "add column  tier int -> BIGINT",
                "add column  _sqlload_load_id text -> VARCHAR",
            ],
            expected_written: &["id", "tier", "_sqlload_load_id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "without the switch, a Postgres table SQLLoad didn't create gets the source's new column, but no _sqlload_* column",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
                metadata("_sqlload_load_id", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: postgres_rules(),
            expected_action: &["add column  tier int -> bigint"],
            expected_written: &["id", "tier"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = ignore leaves the new column out of a Postgres table SQLLoad didn't create, with a warning",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Ignore,
                ..postgres_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = ignore also leaves a pinned column out of a Postgres table SQLLoad didn't create, with a warning, and fails on a constant column it lacks",
            desired: vec![
                source("id", ColumnType::Int),
                pinned("tier", ColumnType::Int),
                constant("tenant_id", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Ignore,
                ..postgres_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "tenant_id is not in the table, which SQLLoad did not create and on_schema_change = \"ignore\" keeps as it is; add it to the table, or remove it from constant_columns",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "on_schema_change = fail refuses the new column of a Postgres table SQLLoad didn't create",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: SchemaRules {
                on_schema_change: OnSchemaChange::Fail,
                ..postgres_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "tier is not in the table, which SQLLoad did not create and on_schema_change = \"fail\" keeps as it is; add it to the table, or exclude it",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "with the switch, a Postgres table SQLLoad didn't create is kept as it is: no column is added",
            desired: vec![
                source("id", ColumnType::Int),
                source("tier", ColumnType::Int),
                metadata("_sqlload_load_id", ColumnType::Text),
            ],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: adopting_rules(Warehouse::Postgres),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 1,
        },
        PlanSchemaTestCase {
            description: "integers sampled from values have no width, so they load into an int32 column as it is",
            desired: vec![inferred("id", ColumnType::Int)],
            live: Some(vec![live("id", ColumnType::Int32)]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a session's 64-bit integers never widen an int32 column by default",
            desired: vec![queried("id", ColumnType::Int)],
            live: Some(vec![live("id", ColumnType::Int32)]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &[],
            expected_blocked: "id is int32 in the table but int in the source; pin the wider type to widen it, for example columns = { id = \"int\" }, or set auto_widen = true",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "auto_widen widens an int32 column for a session's 64-bit integers",
            desired: vec![queried("id", ColumnType::Int)],
            live: Some(vec![live("id", ColumnType::Int32)]),
            rules: SchemaRules {
                auto_widen: true,
                ..clickhouse_rules()
            },
            expected_action: &["widen  id int32 -> int (Nullable(Int64))  in place"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an int pin over an int32 column, which read as int before, fits it as it is",
            desired: vec![pinned("id", ColumnType::Int)],
            live: Some(vec![live("id", ColumnType::Int32)]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "auto_widen widens only inferred columns, so an int pin still fits an int32 column as it is",
            desired: vec![pinned("id", ColumnType::Int)],
            live: Some(vec![live("id", ColumnType::Int32)]),
            rules: SchemaRules {
                auto_widen: true,
                ..clickhouse_rules()
            },
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "an int32 pin fits a 64-bit int column, which holds every value",
            desired: vec![pinned("id", ColumnType::Int32)],
            live: Some(vec![live("id", ColumnType::Int)]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
        PlanSchemaTestCase {
            description: "a source's int32 fits an int32 column",
            desired: vec![source("id", ColumnType::Int32)],
            live: Some(vec![live("id", ColumnType::Int32)]),
            rules: clickhouse_rules(),
            expected_action: &["unchanged"],
            expected_written: &["id"],
            expected_blocked: "",
            expected_fix_flag: None,
            expected_warnings: 0,
        },
    ];
    for test_case in test_cases {
        let plan = plan_schema(
            &test_case.desired,
            test_case.live.as_deref(),
            test_case.rules,
        );
        let written: Vec<&str> = plan
            .write_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        let blocked = plan
            .blocked
            .as_ref()
            .map(Blocked::message)
            .unwrap_or_default();
        assert_eq!(
            plan.action.summary(),
            test_case.expected_action,
            "{}",
            test_case.description
        );
        assert_eq!(
            written, test_case.expected_written,
            "{}",
            test_case.description
        );
        assert!(
            blocked.contains(test_case.expected_blocked)
                && blocked.is_empty() == test_case.expected_blocked.is_empty(),
            "{}: {blocked}",
            test_case.description
        );
        assert_eq!(
            plan.blocked.as_ref().and_then(|blocked| blocked.fix_flag),
            test_case.expected_fix_flag,
            "{}",
            test_case.description
        );
        assert_eq!(
            plan.warnings.len(),
            test_case.expected_warnings,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_an_unpinned_int32_when_planning_then_it_creates_and_adds_the_64_bit_column_as_before() {
    let test_cases = [
        WrittenIntegersTestCase {
            description: "DuckDB creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::DuckDb,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
        WrittenIntegersTestCase {
            description: "Postgres creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::Postgres,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
        WrittenIntegersTestCase {
            description: "ClickHouse creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::ClickHouse,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
        WrittenIntegersTestCase {
            description: "Databricks creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::Databricks,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
        WrittenIntegersTestCase {
            description: "Snowflake creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::Snowflake,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
        WrittenIntegersTestCase {
            description: "BigQuery creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::BigQuery,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
        WrittenIntegersTestCase {
            description: "Parquet files creates and adds int for an unpinned int32, and int32 for a pinned one",
            warehouse: Warehouse::Parquet,
            expected_types: [
                ColumnType::Int,
                ColumnType::Int32,
                ColumnType::Int,
                ColumnType::Int32,
            ],
        },
    ];
    for test_case in test_cases {
        let rules = SchemaRules {
            warehouse: test_case.warehouse,
            ..snowflake_rules()
        };
        let desired = [
            source("id", ColumnType::Int32),
            pinned("small", ColumnType::Int32),
        ];
        let created = plan_schema(&desired, None, rules);
        let added = plan_schema(&desired, Some(&[live("other", ColumnType::Text)]), rules);
        let types: Vec<ColumnType> = created
            .write_columns
            .into_iter()
            .chain(added.write_columns)
            .map(|column| column.column_type)
            .collect();
        assert_eq!(types, test_case.expected_types, "{}", test_case.description);
    }
}

#[test]
fn given_64_bit_integers_and_a_narrower_live_column_when_planning_then_the_plan_lists_the_column_its_insert_checks()
 {
    let test_cases = [
        NarrowedTestCase {
            description: "sampled integers into an int32 column of a table SQLLoad owns are checked",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: clickhouse_rules(),
            expected_narrowed: &["id:int32:true"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "sampled integers into a smallint column are checked against it",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::SmallInt),
            rules: clickhouse_rules(),
            expected_narrowed: &["id:smallint:true"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "with auto_widen the column widens, so nothing is checked",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: SchemaRules {
                auto_widen: true,
                ..clickhouse_rules()
            },
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a table the plan creates, as --reload recreates one, takes int, so nothing is checked against the old column",
            desired: inferred("id", ColumnType::Int),
            live: None,
            rules: clickhouse_rules(),
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a kept table SQLLoad didn't create takes sampled integers into its int32 column, checked",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: adopting_rules(Warehouse::DuckDb),
            expected_narrowed: &["id:int32:false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a kept table never widens, so auto_widen still leaves its int32 column checked",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: SchemaRules {
                auto_widen: true,
                ..adopting_rules(Warehouse::ClickHouse)
            },
            expected_narrowed: &["id:int32:false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "Postgres keeps a table it didn't create, and checks sampled integers into its integer column",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: postgres_rules(),
            expected_narrowed: &["id:int32:false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "an int pin over an int32 column is checked, and auto_widen, which widens only inferred columns, can't widen it",
            desired: pinned("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: SchemaRules {
                auto_widen: true,
                ..clickhouse_rules()
            },
            expected_narrowed: &["id:int32:false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "an int pin over a kept table's int32 column is checked",
            desired: pinned("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: adopting_rules(Warehouse::Databricks),
            expected_narrowed: &["id:int32:false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "an int pin over a smallint column isn't let through: it widens the column, as before",
            desired: pinned("id", ColumnType::Int),
            live: Some(ColumnType::SmallInt),
            rules: clickhouse_rules(),
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a files target writes int files, so it neither checks sampled integers over int32 files nor refuses them",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: SchemaRules {
                warehouse: Warehouse::Parquet,
                ..snowflake_rules()
            },
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "auto_widen can't alter existing files, so a files target still takes sampled integers over int32 files",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: SchemaRules {
                warehouse: Warehouse::Parquet,
                auto_widen: true,
                ..snowflake_rules()
            },
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a typed 64-bit source column isn't checked: it widens the column instead",
            desired: source("id", ColumnType::Int),
            live: Some(ColumnType::Int32),
            rules: clickhouse_rules(),
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "sampled integers into a 64-bit column need no check",
            desired: inferred("id", ColumnType::Int),
            live: Some(ColumnType::Int),
            rules: adopting_rules(Warehouse::DuckDb),
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a model's dates into an existing ClickHouse Date column are checked against its range",
            desired: queried("id", ColumnType::Date),
            live: Some(ColumnType::Native("Nullable(Date)".to_owned())),
            rules: clickhouse_rules(),
            expected_narrowed: &["id:native(\"Nullable(Date)\"):false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a source that can't read a native type still loads its dates into a Date column, checked",
            desired: source("id", ColumnType::Date),
            live: Some(ColumnType::Native("Date".to_owned())),
            rules: SchemaRules {
                native_pins: false,
                ..clickhouse_rules()
            },
            expected_narrowed: &["id:native(\"Date\"):false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a kept ClickHouse table SQLLoad didn't create takes dates into its Date column, checked",
            desired: source("id", ColumnType::Date),
            live: Some(ColumnType::Native(
                "LowCardinality(Nullable(Date))".to_owned(),
            )),
            rules: adopting_rules(Warehouse::ClickHouse),
            expected_narrowed: &["id:native(\"LowCardinality(Nullable(Date))\"):false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "dates into a Date32 column hold every date, so nothing is checked",
            desired: source("id", ColumnType::Date),
            live: Some(ColumnType::Date),
            rules: clickhouse_rules(),
            expected_narrowed: &[],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "a model's wall-clock timestamps into an existing DateTime64(3) column load with no pin, checked for finer digits",
            desired: queried("id", ColumnType::TimestampNtz),
            live: Some(ColumnType::Native("Nullable(DateTime64(3))".to_owned())),
            rules: clickhouse_rules(),
            expected_narrowed: &["id:native(\"Nullable(DateTime64(3))\"):false"],
            expected_written: &["id"],
        },
        NarrowedTestCase {
            description: "zoned timestamps into a DateTime64(3) column with a time zone are checked",
            desired: source("id", ColumnType::TimestampTz),
            live: Some(ColumnType::Native("DateTime64(3, 'UTC')".to_owned())),
            rules: clickhouse_rules(),
            expected_narrowed: &["id:native(\"DateTime64(3, 'UTC')\"):false"],
            expected_written: &["id"],
        },
    ];
    for test_case in test_cases {
        let live = test_case
            .live
            .clone()
            .map(|column_type| vec![live("id", column_type)]);
        let plan = plan_schema(
            std::slice::from_ref(&test_case.desired),
            live.as_deref(),
            test_case.rules,
        );
        let narrowed: Vec<String> = plan
            .narrowed
            .iter()
            .map(|(name, live, widenable)| format!("{name}:{}:{widenable}", live.column_type))
            .collect();
        let written: Vec<&str> = plan
            .write_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(
            (narrowed, written, plan.blocked),
            (
                test_case
                    .expected_narrowed
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
                test_case.expected_written.to_vec(),
                None
            ),
            "{}",
            test_case.description
        );
    }
}
