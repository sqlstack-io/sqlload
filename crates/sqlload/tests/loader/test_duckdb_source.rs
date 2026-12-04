use crate::duckdb_helpers::{duckdb_source_project, existing_table_project};
use crate::helpers::{duckdb_execute, duckdb_text, run_sqlload};
use crate::test_types::{DuckDbSourceTestCase, ExistingTableTestCase};

const SOURCE: &str = "
CREATE SCHEMA sales;
CREATE TABLE sales.orders (
    id INTEGER PRIMARY KEY,
    amount DECIMAL(12,2),
    updated_at TIMESTAMP,
    tags VARCHAR[],
    card VARCHAR,
    region VARCHAR
);
INSERT INTO sales.orders VALUES
    (1, 10.50, '2026-01-01 00:00:00', ['a'], '4111', 'EU'),
    (2, 20.00, '2026-01-02 00:00:00', [], '4222', 'EU'),
    (3, 30.25, '2026-01-03 00:00:00', NULL, '4333', 'US');
CREATE VIEW sales.big_orders AS SELECT id, amount FROM sales.orders WHERE amount > 15;
CREATE TABLE sales.tmp_scratch (x INTEGER);
";

/// A second run's changes: order 2 updated, order 4 added, order 1 untouched.
const CHANGES: &str = "
UPDATE sales.orders SET amount = 21.00, updated_at = '2026-01-05 00:00:00' WHERE id = 2;
INSERT INTO sales.orders VALUES (4, 40.00, '2026-01-06 00:00:00', ['b', 'c'], '4444', 'EU');
";

/// Rows in id order with amount and the tags' JSON, the target's columns, and the view's and query table's rows.
const CHECK: &str = "SELECT (SELECT string_agg(id || ':' || amount || ':' || coalesce(CAST(tags AS VARCHAR), '-'), ',' ORDER BY id) FROM raw.shop__orders) || '|' || (SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'raw' AND table_name = 'shop__orders' AND column_name NOT LIKE '\\_sqlload%' ESCAPE '\\') || '|' || (SELECT count(*) FROM raw.shop__big_orders) || '|' || (SELECT string_agg(CAST(id AS VARCHAR), ',' ORDER BY id) FROM raw.shop__big_query)";

/// A source table whose columns another tool's loader spelled otherwise than the table it made stores them.
const SPELLED_SOURCE: &str = r#"
CREATE TABLE batch2f_totals (
    "ID" BIGINT, "x_return_rate:mean" DOUBLE, to_ VARCHAR, "LOADED_AT" VARCHAR, "refund_share_P" DOUBLE, "New Col" BIGINT
);
INSERT INTO batch2f_totals VALUES (2, 0.25, 'warehouse', '2026-11-01', 0.5, 7);
"#;

/// The target table as another tool made it, upper-cased and one name quoted with a colon, with the row it loaded.
const UPPER_TABLE: &str = r#"
CREATE SCHEMA raw;
CREATE TABLE raw."BATCH2F_TOTALS" ("ID" BIGINT, "X_RETURN_RATE:MEAN" DOUBLE, "TO_" VARCHAR, "LOADED_AT" VARCHAR, "REFUND_SHARE_P" DOUBLE);
INSERT INTO raw."BATCH2F_TOTALS" VALUES (1, 0.1, 'old', '2026-10-01', 0.2);
"#;

/// The same table, its name stored in lower case.
const LOWER_TABLE: &str = r#"
CREATE SCHEMA raw;
CREATE TABLE raw.batch2f_totals ("ID" BIGINT, "X_RETURN_RATE:MEAN" DOUBLE, "TO_" VARCHAR, "LOADED_AT" VARCHAR, "REFUND_SHARE_P" DOUBLE);
INSERT INTO raw.batch2f_totals VALUES (1, 0.1, 'old', '2026-10-01', 0.2);
"#;

/// The tables of `raw` as stored, then the table's rows without SQLLoad's columns, by their stored names.
const EXISTING_CHECK: &str = "SELECT (SELECT string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'raw' AND table_name NOT LIKE '\\_sqlload%' ESCAPE '\\') || '|' || (SELECT string_agg(CAST(r AS VARCHAR), ';' ORDER BY CAST(r AS VARCHAR)) FROM (SELECT COLUMNS('^[^_]') FROM raw.batch2f_totals) r)";

#[test]
fn given_a_duckdb_source_when_loading_again_then_the_cursor_merges_only_changes_and_sync_deletes_removes_gone_rows()
-> Result<(), String> {
    let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
    let (source, target) = (
        folder.path().join("shop.duckdb"),
        folder.path().join("out.duckdb"),
    );
    duckdb_execute(&source, SOURCE)?;
    let config = folder.path().join("sqlload.toml");
    std::fs::write(&config, duckdb_source_project(&source, &target))
        .map_err(|error| error.to_string())?;
    let (planned, plan) = run_sqlload(&config, &["plan"], ("", ""))?;
    assert!(planned, "{plan}");
    for table in [
        "raw.shop__orders",
        "raw.shop__big_orders",
        "raw.shop__big_query",
    ] {
        assert!(plan.contains(table), "plan lists {table}: {plan}");
    }
    assert!(
        !plan.contains("tmp_scratch"),
        "exclude drops the table: {plan}"
    );
    let test_cases = [
        DuckDbSourceTestCase {
            description: "the first load: only EU rows, card excluded, tags as JSON, the view and the query",
            source_change: "",
            arguments: &["load"],
            expected_rows: r#"1:10.50:["a"],2:20.00:[]|id,amount,updated_at,tags,region|2|3"#,
        },
        DuckDbSourceTestCase {
            description: "the second load merges the updated and new rows the cursor finds",
            source_change: CHANGES,
            arguments: &["load"],
            expected_rows: r#"1:10.50:["a"],2:21.00:[],4:40.00:["b","c"]|id,amount,updated_at,tags,region|3|3,4"#,
        },
        DuckDbSourceTestCase {
            description: "--sync-deletes removes the row the source no longer holds",
            source_change: "DELETE FROM sales.orders WHERE id = 1",
            arguments: &["load", "--sync-deletes"],
            expected_rows: r#"2:21.00:[],4:40.00:["b","c"]|id,amount,updated_at,tags,region|3|3,4"#,
        },
    ];
    for test_case in test_cases {
        duckdb_execute(&source, test_case.source_change)?;
        let (loaded, output) = run_sqlload(&config, test_case.arguments, ("", ""))?;
        assert!(loaded, "{}:\n{output}", test_case.description);
        assert_eq!(
            duckdb_text(&target, CHECK)?,
            test_case.expected_rows,
            "{}",
            test_case.description
        );
    }
    Ok(())
}

#[test]
fn given_a_table_another_tool_made_in_another_case_when_loading_then_rows_land_in_its_columns_under_its_names()
-> Result<(), String> {
    let test_cases = [
        ExistingTableTestCase {
            description: "an upper-case table DuckDB resolves the planned name to: rows load into its columns, only the new column is added",
            existing: UPPER_TABLE,
            arguments: &["load"],
            expected_rows: "BATCH2F_TOTALS|{'ID': 1, 'X_RETURN_RATE:MEAN': 0.1, 'TO_': old, 'LOADED_AT': 2026-10-01, 'REFUND_SHARE_P': 0.2, 'new_col': NULL};{'ID': 2, 'X_RETURN_RATE:MEAN': 0.25, 'TO_': warehouse, 'LOADED_AT': 2026-11-01, 'REFUND_SHARE_P': 0.5, 'new_col': 7}",
        },
        ExistingTableTestCase {
            description: "--select spelling the table as it is stored selects the table the load plans in lower case",
            existing: UPPER_TABLE,
            arguments: &["load", "--select", "BATCH2F_TOTALS"],
            expected_rows: "BATCH2F_TOTALS|{'ID': 1, 'X_RETURN_RATE:MEAN': 0.1, 'TO_': old, 'LOADED_AT': 2026-10-01, 'REFUND_SHARE_P': 0.2, 'new_col': NULL};{'ID': 2, 'X_RETURN_RATE:MEAN': 0.25, 'TO_': warehouse, 'LOADED_AT': 2026-11-01, 'REFUND_SHARE_P': 0.5, 'new_col': 7}",
        },
        ExistingTableTestCase {
            description: "control: --select spelling it as the load plans it selects it too",
            existing: UPPER_TABLE,
            arguments: &["load", "--select", "batch2f_totals"],
            expected_rows: "BATCH2F_TOTALS|{'ID': 1, 'X_RETURN_RATE:MEAN': 0.1, 'TO_': old, 'LOADED_AT': 2026-10-01, 'REFUND_SHARE_P': 0.2, 'new_col': NULL};{'ID': 2, 'X_RETURN_RATE:MEAN': 0.25, 'TO_': warehouse, 'LOADED_AT': 2026-11-01, 'REFUND_SHARE_P': 0.5, 'new_col': 7}",
        },
        ExistingTableTestCase {
            description: "--reload rebuilds the upper-case table under its own names, rather than replacing them with snake_case ones",
            existing: UPPER_TABLE,
            arguments: &["load", "--reload", "--yes"],
            expected_rows: "BATCH2F_TOTALS|{'ID': 2, 'X_RETURN_RATE:MEAN': 0.25, 'TO_': warehouse, 'LOADED_AT': 2026-11-01, 'REFUND_SHARE_P': 0.5, 'new_col': 7}",
        },
        ExistingTableTestCase {
            description: "the same table stored in lower case loads the same way",
            existing: LOWER_TABLE,
            arguments: &["load"],
            expected_rows: "batch2f_totals|{'ID': 1, 'X_RETURN_RATE:MEAN': 0.1, 'TO_': old, 'LOADED_AT': 2026-10-01, 'REFUND_SHARE_P': 0.2, 'new_col': NULL};{'ID': 2, 'X_RETURN_RATE:MEAN': 0.25, 'TO_': warehouse, 'LOADED_AT': 2026-11-01, 'REFUND_SHARE_P': 0.5, 'new_col': 7}",
        },
        ExistingTableTestCase {
            description: "with no table yet, the new table and its columns take snake_case",
            existing: "",
            arguments: &["load"],
            expected_rows: "batch2f_totals|{'id': 2, 'x_return_rate_mean': 0.25, 'tox': warehouse, 'loaded_at': 2026-11-01, 'refund_share_p': 0.5, 'new_col': 7}",
        },
    ];
    for test_case in test_cases {
        let folder = tempfile::tempdir().map_err(|error| error.to_string())?;
        let (source, target) = (
            folder.path().join("totals.duckdb"),
            folder.path().join("out.duckdb"),
        );
        duckdb_execute(&source, SPELLED_SOURCE)?;
        duckdb_execute(&target, test_case.existing)?;
        let config = folder.path().join("sqlload.toml");
        std::fs::write(&config, existing_table_project(&source, &target))
            .map_err(|error| error.to_string())?;
        let (loaded, output) = run_sqlload(&config, test_case.arguments, ("", ""))?;
        assert!(loaded, "{}:\n{output}", test_case.description);
        assert_eq!(
            duckdb_text(&target, EXISTING_CHECK)?,
            test_case.expected_rows,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
