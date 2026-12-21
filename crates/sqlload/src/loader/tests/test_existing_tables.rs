use crate::adapters::contract::models::ChangeApply;
use crate::column_types::models::Warehouse;
use crate::load_naming::models::Compat;
use crate::loader::tests::helpers::{
    cursorless_fix_for, existing_table_load, merge_rebuilds, null_cursor_loads, write_refusal_for,
};
use crate::loader::tests::test_types::{
    CursorlessFixTestCase, ExistingTableTestCase, MergeRebuildTestCase, NullCursorTestCase,
    WriteRefusalTestCase,
};
use crate::project::models::{Deletes, WriteStrategy};
use crate::row_batches::models::Unnest;

/// A table made by hand, before any load: no `_sqlload_*` column, a column the source lacks, one row, and its own comment.
const BY_HAND: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP, note VARCHAR DEFAULT 'by hand');
INSERT INTO raw.shop__orders (id, name, updated_at) VALUES (1, 'old first', '2025-12-31 00:00:00');
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

/// The same table, but holding row 0 instead, so an append adds the source's rows beside it.
const BY_HAND_ROW_0: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP, note VARCHAR DEFAULT 'by hand');
INSERT INTO raw.shop__orders (id, name, updated_at) VALUES (0, 'older', '2025-12-31 00:00:00');
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

/// The same table holding rows 0 and 1, so a keyed write replaces row 1 and keeps row 0.
const BY_HAND_ROWS_0_1: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP, note VARCHAR DEFAULT 'by hand');
INSERT INTO raw.shop__orders (id, name, updated_at) VALUES (0, 'older', '2025-12-30 00:00:00'), (1, 'old first', '2025-12-31 00:00:00');
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

/// A table made by hand whose `name` column holds integers, which the source's text doesn't fit.
const BY_HAND_INTEGER_NAME: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name BIGINT, updated_at TIMESTAMP, note VARCHAR DEFAULT 'by hand');
INSERT INTO raw.shop__orders (id, name, updated_at) VALUES (0, 7, '2025-12-31 00:00:00');
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

/// A table SQLLoad created: it has `_sqlload_load_id`, and lacks the source's `updated_at`.
const OWNED: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, note VARCHAR DEFAULT 'by hand', _sqlload_load_id VARCHAR, _sqlload_loaded_at TIMESTAMPTZ);
INSERT INTO raw.shop__orders (id, name, _sqlload_load_id) VALUES (1, 'old first', 'earlier');
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

/// A table made by hand holding exactly the source's columns, which a merge writes every one of.
const BY_HAND_SOURCE_COLUMNS: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO raw.shop__orders VALUES (1, 'old first', '2025-12-31 00:00:00');";

/// The same table as SQLLoad creates it, with its `_sqlload_*` columns.
const OWNED_SOURCE_COLUMNS: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP, _sqlload_load_id VARCHAR, _sqlload_loaded_at TIMESTAMPTZ);
INSERT INTO raw.shop__orders VALUES (1, 'old first', '2025-12-31 00:00:00', 'earlier', '2025-12-31 00:00:00');";

/// A table SQLLoad created whose rows all have a NULL cursor, so its cursor gives no maximum.
const UNDATED: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP, note VARCHAR, _sqlload_load_id VARCHAR, _sqlload_loaded_at TIMESTAMPTZ);
INSERT INTO raw.shop__orders (id, name, _sqlload_load_id) VALUES (7, 'undated', 'earlier'), (8, 'also undated', 'earlier');
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

/// The same table without a cursor column, holding one row.
const CURSORLESS: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, note VARCHAR, _sqlload_load_id VARCHAR, _sqlload_loaded_at TIMESTAMPTZ);
INSERT INTO raw.shop__orders (id, name, _sqlload_load_id) VALUES (7, 'no cursor', 'earlier');";

/// The same table without rows.
const CURSORLESS_EMPTY: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, note VARCHAR, _sqlload_load_id VARCHAR, _sqlload_loaded_at TIMESTAMPTZ);";

/// A table made by hand, before any load, whose one row has a NULL cursor.
const UNDATED_BY_HAND: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO raw.shop__orders (id, name) VALUES (7, 'undated');";

/// The settings of a `delete_insert` by cursor `updated_at`.
const DELETE_INSERT: &str = "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"";

/// The settings of an `append` by cursor `updated_at`.
const APPEND: &str = "write_strategy = \"append\"\ncursor_column = \"updated_at\"";

/// The stop of a load into a table SQLLoad created that has rows but no cursor value.
const STOPPED_FOR_RELOAD: &str = "the table has rows but no updated_at value, so this load would read every row again and duplicate the rows already there; run it once with --reload";

/// A source's orders, each with a cursor.
const DATED_ORDERS: &str = "CREATE TABLE orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO orders VALUES (1, 'first', '2026-01-01 00:00:00'), (2, 'second', '2026-01-02 00:00:00');";

/// A source's orders, none with a cursor.
const UNDATED_ORDERS: &str = "CREATE TABLE orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO orders VALUES (1, 'first', NULL), (2, 'second', NULL), (3, 'third', NULL);";

/// A source's orders, two with a cursor (the smallest 2026-01-02) and one without.
const MIXED_ORDERS: &str = "CREATE TABLE orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP);
INSERT INTO orders VALUES (1, 'first', '2026-01-02 00:00:00'), (2, 'second', '2026-01-04 00:00:00'), (3, 'third', NULL);";

/// The same table without rows.
const EMPTY_OWNED: &str = "CREATE SCHEMA raw;
CREATE TABLE raw.shop__orders (id BIGINT, name VARCHAR, updated_at TIMESTAMP, note VARCHAR, _sqlload_load_id VARCHAR, _sqlload_loaded_at TIMESTAMPTZ);
COMMENT ON TABLE raw.shop__orders IS 'made by hand';";

const KEEP: &str = "keep_existing_tables = true";

const COLUMNS_BY_HAND: &[&str] = &["id", "name", "updated_at", "note"];

const ADOPTING_LINE: &str = "adopting existing table raw.shop__orders";

#[test]
fn given_an_existing_duckdb_table_when_loading_into_it_then_keep_existing_tables_loads_one_sqlload_didnt_create_as_it_is()
 {
    let test_cases = [
        ExistingTableTestCase {
            description: "append into a table SQLLoad didn't create writes the rows, adds no column and no _sqlload_* column, and leaves the extra column to its default",
            table: BY_HAND_ROW_0,
            target: KEEP,
            settings: "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
            expected_adopting: true,
            expected_error: "",
            expected_columns: COLUMNS_BY_HAND,
            expected_rows: &["0:older:by hand", "1:first:by hand", "2:second:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "merge into a table SQLLoad didn't create updates its row by key and adds the new one, in the same table",
            table: BY_HAND,
            target: KEEP,
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"",
            expected_adopting: true,
            expected_error: "",
            expected_columns: COLUMNS_BY_HAND,
            expected_rows: &["1:first:by hand", "2:second:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "a column whose type the source doesn't fit is refused by name with both types, and nothing is written",
            table: BY_HAND_INTEGER_NAME,
            target: KEEP,
            settings: "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
            expected_adopting: false,
            expected_error: "name is int in the table, which SQLLoad did not create and does not alter, and text values would not all load exactly there; change the column's type, or exclude it",
            expected_columns: COLUMNS_BY_HAND,
            expected_rows: &["0:7:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "replace into a table SQLLoad didn't create is refused at plan time, and its rows stay",
            table: BY_HAND,
            target: KEEP,
            settings: "write_strategy = \"replace\"",
            expected_adopting: false,
            expected_error: "raw.shop__orders exists and SQLLoad didn't create it; write_strategy replace would replace all of its rows, so SQLLoad won't load it yet. Fix: load it with write_strategy = \"append\" or \"merge\"",
            expected_columns: COLUMNS_BY_HAND,
            expected_rows: &["1:old first:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "delete_insert by replace_key into a table SQLLoad didn't create replaces the rows of each loaded key and keeps the others, adding no column",
            table: BY_HAND_ROWS_0_1,
            target: KEEP,
            settings: "write_strategy = \"delete_insert\"\nreplace_key = [\"id\"]",
            expected_adopting: true,
            expected_error: "",
            expected_columns: COLUMNS_BY_HAND,
            expected_rows: &["0:older:by hand", "1:first:by hand", "2:second:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "delete_insert by cursor range into a table SQLLoad didn't create is refused at plan time, and its rows stay",
            table: BY_HAND,
            target: KEEP,
            settings: "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
            expected_adopting: false,
            expected_error: "raw.shop__orders exists and SQLLoad didn't create it; write_strategy delete_insert would replace the rows of every cursor range it reads, so SQLLoad won't load it yet",
            expected_columns: COLUMNS_BY_HAND,
            expected_rows: &["1:old first:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "without the switch, append alters a table SQLLoad didn't create, adding the _sqlload_* columns, as before",
            table: BY_HAND_ROW_0,
            target: "",
            settings: "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
            expected_adopting: false,
            expected_error: "",
            expected_columns: &[
                "id",
                "name",
                "updated_at",
                "note",
                "_sqlload_load_id",
                "_sqlload_loaded_at",
            ],
            expected_rows: &["0:older:by hand", "1:first:by hand", "2:second:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "without the switch, replace swaps a new table in for one SQLLoad didn't create, as before",
            table: BY_HAND,
            target: "",
            settings: "write_strategy = \"replace\"",
            expected_adopting: false,
            expected_error: "",
            expected_columns: &[
                "id",
                "name",
                "updated_at",
                "note",
                "_sqlload_load_id",
                "_sqlload_loaded_at",
            ],
            expected_rows: &["1:first:by hand", "2:second:by hand"],
            expected_recreated: true,
        },
        ExistingTableTestCase {
            description: "with the switch, a table SQLLoad created still gets its new column, as without it",
            table: OWNED,
            target: KEEP,
            settings: "write_strategy = \"append\"",
            expected_adopting: false,
            expected_error: "",
            expected_columns: &[
                "id",
                "name",
                "note",
                "_sqlload_load_id",
                "_sqlload_loaded_at",
                "updated_at",
            ],
            expected_rows: &["1:first:by hand", "1:old first:by hand", "2:second:by hand"],
            expected_recreated: false,
        },
        ExistingTableTestCase {
            description: "with the switch, replace still swaps a new table in for one SQLLoad created, as without it",
            table: OWNED,
            target: KEEP,
            settings: "write_strategy = \"replace\"",
            expected_adopting: false,
            expected_error: "",
            expected_columns: &[
                "id",
                "name",
                "note",
                "_sqlload_load_id",
                "_sqlload_loaded_at",
                "updated_at",
            ],
            expected_rows: &["1:first:by hand", "2:second:by hand"],
            expected_recreated: true,
        },
    ];
    for test_case in test_cases {
        let load = existing_table_load(&test_case)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert!(
            load.error.contains(test_case.expected_error)
                && load.error.is_empty() == test_case.expected_error.is_empty(),
            "{}: {}",
            test_case.description,
            load.error
        );
        assert_eq!(
            (
                load.plan_text.contains(ADOPTING_LINE),
                load.plan_json.contains(ADOPTING_LINE)
            ),
            (test_case.expected_adopting, test_case.expected_adopting),
            "{}: {}",
            test_case.description,
            load.plan_text
        );
        assert_eq!(
            load.columns, test_case.expected_columns,
            "{}: columns before {:?}",
            test_case.description, load.columns_before
        );
        assert!(
            !test_case.expected_adopting || load.columns == load.columns_before,
            "{}: an adopted table's columns changed from {:?}",
            test_case.description,
            load.columns_before
        );
        assert_eq!(
            load.rows, test_case.expected_rows,
            "{}",
            test_case.description
        );
        assert_eq!(
            load.comment.as_deref() != Some("made by hand"),
            test_case.expected_recreated,
            "{}: comment {:?}",
            test_case.description,
            load.comment
        );
    }
}

#[test]
fn given_an_existing_table_whose_cursor_gives_no_maximum_when_loading_by_its_cursor_then_one_with_rows_stops_at_plan_and_an_empty_one_loads()
 {
    let test_cases = [
        NullCursorTestCase {
            description: "delete_insert into a table SQLLoad created whose every cursor is NULL stops at plan, and its rows stay",
            source: DATED_ORDERS,
            table: UNDATED,
            target: "",
            settings: DELETE_INSERT,
            between: &[],
            runs: 1,
            expected_error: STOPPED_FOR_RELOAD,
            expected_rows: &["7:undated:NULL", "8:also undated:NULL"],
        },
        NullCursorTestCase {
            description: "append into a table SQLLoad created whose every cursor is NULL stops at plan, and its rows stay",
            source: DATED_ORDERS,
            table: UNDATED,
            target: "",
            settings: APPEND,
            between: &[],
            runs: 1,
            expected_error: STOPPED_FOR_RELOAD,
            expected_rows: &["7:undated:NULL", "8:also undated:NULL"],
        },
        NullCursorTestCase {
            description: "delete_insert into a table with rows but no cursor column stops at plan, as append does, and its rows stay",
            source: DATED_ORDERS,
            table: CURSORLESS,
            target: "",
            settings: DELETE_INSERT,
            between: &[],
            runs: 1,
            expected_error: "the table has no updated_at column yet, so this load would read every row again and duplicate the rows already there; run it once with --reload",
            expected_rows: &["7:no cursor:NULL"],
        },
        NullCursorTestCase {
            description: "delete_insert into an empty table without the cursor column adds it and loads, replacing only from the smallest loaded cursor",
            source: DATED_ORDERS,
            table: CURSORLESS_EMPTY,
            target: "",
            settings: DELETE_INSERT,
            between: &["INSERT INTO raw.shop__orders (id, name) VALUES (9, 'meanwhile')"],
            runs: 1,
            expected_error: "",
            expected_rows: &[
                "1:first:2026-01-01",
                "2:second:2026-01-02",
                "9:meanwhile:NULL",
            ],
        },
        NullCursorTestCase {
            description: "cursor_start lets delete_insert load into a table with rows but no cursor column, keeping its rows",
            source: DATED_ORDERS,
            table: CURSORLESS,
            target: "",
            settings: "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"\ncursor_start = \"2026-01-02T00:00:00\"",
            between: &[],
            runs: 1,
            expected_error: "",
            expected_rows: &["2:second:2026-01-02", "7:no cursor:NULL"],
        },
        NullCursorTestCase {
            description: "a source whose every cursor is NULL loads into an empty table once, then stops at plan",
            source: UNDATED_ORDERS,
            table: EMPTY_OWNED,
            target: "",
            settings: DELETE_INSERT,
            between: &[],
            runs: 2,
            expected_error: STOPPED_FOR_RELOAD,
            expected_rows: &["1:first:NULL", "2:second:NULL", "3:third:NULL"],
        },
        NullCursorTestCase {
            description: "an empty table loads every row",
            source: DATED_ORDERS,
            table: EMPTY_OWNED,
            target: "",
            settings: DELETE_INSERT,
            between: &[],
            runs: 1,
            expected_error: "",
            expected_rows: &["1:first:2026-01-01", "2:second:2026-01-02"],
        },
        NullCursorTestCase {
            description: "a table empty at plan replaces the NULL-cursor rows and those from the smallest loaded cursor on, keeping the rows below it",
            source: MIXED_ORDERS,
            table: EMPTY_OWNED,
            target: "",
            settings: DELETE_INSERT,
            between: &[
                "INSERT INTO raw.shop__orders (id, name, updated_at) VALUES (4, 'before', '2026-01-01'), (5, 'at the smallest', '2026-01-02'), (6, 'between', '2026-01-03'), (9, 'undated', NULL)",
            ],
            runs: 1,
            expected_error: "",
            expected_rows: &[
                "1:first:2026-01-02",
                "2:second:2026-01-04",
                "3:third:NULL",
                "4:before:2026-01-01",
            ],
        },
        NullCursorTestCase {
            description: "cursor_start gives the range a start, so a table whose every cursor is NULL loads from it and keeps its rows",
            source: DATED_ORDERS,
            table: UNDATED,
            target: "",
            settings: "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"\ncursor_start = \"2026-01-02T00:00:00\"",
            between: &[],
            runs: 1,
            expected_error: "",
            expected_rows: &[
                "2:second:2026-01-02",
                "7:undated:NULL",
                "8:also undated:NULL",
            ],
        },
        NullCursorTestCase {
            description: "a table SQLLoad didn't create, kept as it is, is to be filled or given cursor_start",
            source: DATED_ORDERS,
            table: UNDATED_BY_HAND,
            target: KEEP,
            settings: APPEND,
            between: &[],
            runs: 1,
            expected_error: "the table has rows but no updated_at value, so this load would read every row again and duplicate the rows already there; fill updated_at on the existing rows, or set cursor_start",
            expected_rows: &["7:undated:NULL"],
        },
    ];
    for test_case in test_cases {
        let loads = null_cursor_loads(&test_case)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let (last, earlier) = loads.split_last().expect("a load ran");
        for (run, (error, _)) in earlier.iter().enumerate() {
            assert_eq!(error, "", "{}: load {}", test_case.description, run + 1);
        }
        assert!(
            last.0.contains(test_case.expected_error)
                && last.0.is_empty() == test_case.expected_error.is_empty(),
            "{}: {}",
            test_case.description,
            last.0
        );
        assert_eq!(last.1, test_case.expected_rows, "{}", test_case.description);
    }
}

#[test]
fn given_a_table_with_rows_but_no_cursor_value_when_naming_the_fix_then_each_kind_of_table_gets_one_it_can_take()
 {
    let test_cases = [
        CursorlessFixTestCase {
            description: "a table SQLLoad created is reloaded",
            warehouse: Warehouse::Snowflake,
            keep_existing_tables: false,
            live: &["id", "updated_at", "_sqlload_load_id"],
            expected_fix: "run it once with --reload",
        },
        CursorlessFixTestCase {
            description: "a Postgres table SQLLoad created is reloaded too, which empties and refills it in place",
            warehouse: Warehouse::Postgres,
            keep_existing_tables: false,
            live: &["id", "updated_at", "_sqlload_load_id"],
            expected_fix: "run it once with --reload",
        },
        CursorlessFixTestCase {
            description: "a Postgres table SQLLoad didn't create has its cursor filled or a cursor_start set",
            warehouse: Warehouse::Postgres,
            keep_existing_tables: false,
            live: &["id", "updated_at"],
            expected_fix: "fill updated_at on the existing rows, or set cursor_start",
        },
        CursorlessFixTestCase {
            description: "a table the load adopts has its cursor filled or a cursor_start set",
            warehouse: Warehouse::Databricks,
            keep_existing_tables: true,
            live: &["id", "updated_at"],
            expected_fix: "fill updated_at on the existing rows, or set cursor_start",
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            cursorless_fix_for(&test_case).as_deref(),
            Ok(test_case.expected_fix),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_an_existing_table_when_planning_a_write_that_replaces_its_rows_then_one_the_load_adopts_is_refused_on_every_warehouse()
 {
    let test_cases = [
        WriteRefusalTestCase {
            description: "without the switch, Postgres still empties and refills a table SQLLoad didn't create",
            warehouse: Warehouse::Postgres,
            keep_existing_tables: false,
            strategy: WriteStrategy::Replace,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
        WriteRefusalTestCase {
            description: "without the switch, Postgres reloads a table SQLLoad didn't create in place, as replace does",
            warehouse: Warehouse::Postgres,
            keep_existing_tables: false,
            strategy: WriteStrategy::Append,
            replace_key: &[],
            live: &["id"],
            reload: true,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
        WriteRefusalTestCase {
            description: "with the switch, Postgres refuses replace into a table SQLLoad didn't create, as every warehouse does",
            warehouse: Warehouse::Postgres,
            keep_existing_tables: true,
            strategy: WriteStrategy::Replace,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "exists and SQLLoad didn't create it; write_strategy replace would replace all of its rows, so SQLLoad won't load it yet",
        },
        WriteRefusalTestCase {
            description: "with the switch, Snowflake loads delete_insert by replace_key into a table SQLLoad didn't create",
            warehouse: Warehouse::Snowflake,
            keep_existing_tables: true,
            strategy: WriteStrategy::DeleteInsert,
            replace_key: &["id"],
            live: &["ID"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
        WriteRefusalTestCase {
            description: "with the switch, ClickHouse refuses delete_insert by replace_key into a table SQLLoad didn't create, as it would copy the table and swap the copy in",
            warehouse: Warehouse::ClickHouse,
            keep_existing_tables: true,
            strategy: WriteStrategy::DeleteInsert,
            replace_key: &["id"],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "a ClickHouse delete_insert publishes the partitions of its keys by copying the table and swapping the copy in",
        },
        WriteRefusalTestCase {
            description: "with the switch, --reload of a table SQLLoad didn't create is refused, as it would drop and recreate it",
            warehouse: Warehouse::DuckDb,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: true,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "--reload would drop and recreate it",
        },
        WriteRefusalTestCase {
            description: "with the switch, merge into a table SQLLoad didn't create isn't refused",
            warehouse: Warehouse::Snowflake,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
        WriteRefusalTestCase {
            description: "with the switch, ClickHouse refuses merge into a table SQLLoad didn't create, as it would copy the table and swap the copy in",
            warehouse: Warehouse::ClickHouse,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "a ClickHouse merge publishes its partitions by copying the table and swapping the copy in, which would lose the rows other writers add meanwhile, so SQLLoad won't load it yet. Fix: load it into a table SQLLoad creates",
        },
        WriteRefusalTestCase {
            description: "with the switch, ClickHouse refuses append into a table SQLLoad didn't create, as one touching several partitions would copy the table and swap the copy in",
            warehouse: Warehouse::ClickHouse,
            keep_existing_tables: true,
            strategy: WriteStrategy::Append,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "a ClickHouse append publishes its rows, wherever they touch more than one partition, by copying the table and swapping the copy in",
        },
        WriteRefusalTestCase {
            description: "without the switch, ClickHouse still merges into a table SQLLoad didn't create",
            warehouse: Warehouse::ClickHouse,
            keep_existing_tables: false,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
        WriteRefusalTestCase {
            description: "with the switch, every postgres_cdc load into a table SQLLoad didn't create is refused, not only its snapshot",
            warehouse: Warehouse::DuckDb,
            keep_existing_tables: true,
            strategy: WriteStrategy::Append,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: Some(ChangeApply::Changelog),
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "SQLLoad loads no postgres_cdc table into such a table, as its snapshot would replace all of its rows",
        },
        WriteRefusalTestCase {
            description: "with the switch, --sync-deletes of a merge into a table SQLLoad didn't create is refused, as its key scan marks rows by _sqlload_* columns",
            warehouse: Warehouse::DuckDb,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: Some((Deletes::Hard, true, None)),
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "--sync-deletes marks the rows of keys the source no longer holds by the _sqlload_* columns, which it lacks, so SQLLoad won't load it yet. Fix: load it without --sync-deletes",
        },
        WriteRefusalTestCase {
            description: "with the switch, deletes = soft into a table SQLLoad didn't create is refused, as it lacks _sqlload_deleted_at",
            warehouse: Warehouse::BigQuery,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: Some((Deletes::Soft, false, None)),
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "deletes = \"soft\" marks deleted rows in _sqlload_deleted_at, which it lacks, so SQLLoad won't load it yet. Fix: set deletes = \"hard\"",
        },
        WriteRefusalTestCase {
            description: "with the switch, deletes_from with deletes = hard into a table SQLLoad didn't create isn't refused, as its tombstones delete rows by key",
            warehouse: Warehouse::DuckDb,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: Some((Deletes::Hard, false, Some("audit.deleted_orders"))),
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
        WriteRefusalTestCase {
            description: "with the switch, unnest into a table SQLLoad didn't create is refused, as its child rows link to their parent by _sqlload_row_id",
            warehouse: Warehouse::Snowflake,
            keep_existing_tables: true,
            strategy: WriteStrategy::Append,
            replace_key: &[],
            live: &["ID"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::Paths(vec!["items".to_owned()]),
            compat: Compat::Sqlload,
            expected_refusal: "unnest links its child tables' rows to their parent rows by _sqlload_row_id, which it lacks, so SQLLoad won't load it yet. Fix: load it without unnest",
        },
        WriteRefusalTestCase {
            description: "with the switch, unnest under compat = dlt into a table SQLLoad didn't create is refused, naming the row id dlt gives",
            warehouse: Warehouse::DuckDb,
            keep_existing_tables: true,
            strategy: WriteStrategy::Merge,
            replace_key: &[],
            live: &["id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::Paths(vec!["items".to_owned()]),
            compat: Compat::Dlt,
            expected_refusal: "unnest links its child tables' rows to their parent rows by _dlt_id, which it lacks, so SQLLoad won't load it yet. Fix: load it without unnest",
        },
        WriteRefusalTestCase {
            description: "with the switch, replace into a table SQLLoad created isn't refused",
            warehouse: Warehouse::DuckDb,
            keep_existing_tables: true,
            strategy: WriteStrategy::Replace,
            replace_key: &[],
            live: &["id", "_sqlload_load_id"],
            reload: false,
            cdc: None,
            deletes: None,
            unnest: Unnest::None,
            compat: Compat::Sqlload,
            expected_refusal: "",
        },
    ];
    for test_case in test_cases {
        let refusal = write_refusal_for(&test_case)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert!(
            refusal.contains(test_case.expected_refusal)
                && refusal.is_empty() == test_case.expected_refusal.is_empty(),
            "{}: {refusal}",
            test_case.description
        );
    }
}

#[test]
fn given_a_duckdb_merge_whose_every_column_it_writes_when_asking_whether_it_may_rebuild_the_table_then_one_the_load_adopts_never_does()
 {
    let test_cases = [
        MergeRebuildTestCase {
            description: "a table SQLLoad didn't create, under the switch, is never rebuilt beside itself and swapped in",
            table: BY_HAND_SOURCE_COLUMNS,
            target: KEEP,
            expected_rebuilds: false,
        },
        MergeRebuildTestCase {
            description: "a table SQLLoad created may be rebuilt under the switch, as without it",
            table: OWNED_SOURCE_COLUMNS,
            target: KEEP,
            expected_rebuilds: true,
        },
    ];
    for test_case in test_cases {
        let rebuilds = merge_rebuilds(&test_case)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            rebuilds, test_case.expected_rebuilds,
            "{}",
            test_case.description
        );
    }
}
