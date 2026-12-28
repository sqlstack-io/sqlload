use crate::adapters::contract::models::{TableName, WriteMode};
use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::loader::_helpers::render::object_item;
use crate::loader::_helpers::specs::create_build;
use crate::loader::_helpers::table_plan::blocked_table;
use crate::loader::tests::helpers::{added, python_spec, rebuild, widen};
use crate::loader::tests::test_types::{
    BuildCreateTestCase, ChangeGroupTestCase, ChangeStatementTestCase,
};
use crate::schema_plan::models::{ColumnOrigin, DesiredColumn, LiveColumn, TableAction};

#[test]
fn given_a_table_whose_column_a_load_widens_when_printing_the_plan_then_its_change_line_names_the_statement_its_warehouse_runs()
 {
    let test_cases = [
        ChangeStatementTestCase {
            description: "Snowflake changes the column's type in place",
            warehouse: Warehouse::Snowflake,
            change: widen,
            expected_line: "widen  qty int -> decimal(20,0) (NUMBER(20,0))  in place: ALTER TABLE \"RAW\".\"LOTS\" ALTER COLUMN \"qty\" SET DATA TYPE NUMBER(20,0)",
        },
        ChangeStatementTestCase {
            description: "DuckDB changes the column's type in place",
            warehouse: Warehouse::DuckDb,
            change: widen,
            expected_line: "widen  qty int -> decimal(20,0) (DECIMAL(20,0))  in place: ALTER TABLE \"raw\".\"lots\" ALTER COLUMN \"qty\" TYPE DECIMAL(20,0)",
        },
        ChangeStatementTestCase {
            description: "Postgres changes the column's type in place",
            warehouse: Warehouse::Postgres,
            change: widen,
            expected_line: "widen  qty int -> decimal(20,0) (numeric(20,0))  in place: ALTER TABLE \"raw\".\"lots\" ALTER COLUMN \"qty\" TYPE numeric(20,0) USING \"qty\"::numeric(20,0)",
        },
        ChangeStatementTestCase {
            description: "ClickHouse modifies the column",
            warehouse: Warehouse::ClickHouse,
            change: widen,
            expected_line: "widen  qty int -> decimal(20,0) (Nullable(Decimal(20, 0)))  in place: ALTER TABLE `raw`.`lots` MODIFY COLUMN `qty` Nullable(Decimal(20, 0))",
        },
        ChangeStatementTestCase {
            description: "Databricks turns type widening on before it widens the column",
            warehouse: Warehouse::Databricks,
            change: widen,
            expected_line: "widen  qty int -> decimal(20,0) (DECIMAL(20,0))  in place: ALTER TABLE `raw`.`lots` SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true'); ALTER TABLE `raw`.`lots` ALTER COLUMN `qty` TYPE DECIMAL(20,0)",
        },
        ChangeStatementTestCase {
            description: "BigQuery widens the column in place",
            warehouse: Warehouse::BigQuery,
            change: widen,
            expected_line: "widen  qty int -> decimal(20,0) (NUMERIC(20,0))  in place: ALTER TABLE `raw`.`lots` ALTER COLUMN `qty` SET DATA TYPE NUMERIC(20,0)",
        },
        ChangeStatementTestCase {
            description: "BigQuery rewrites the table for a widen it can't make in place, naming the one rewrite",
            warehouse: Warehouse::BigQuery,
            change: rebuild,
            expected_line: "rebuild  qty int -> decimal(20,0) (NUMERIC(20,0)): CREATE OR REPLACE TABLE `raw`.`lots` (`qty` NUMERIC(20,0)) AS SELECT CAST(`qty` AS NUMERIC(20,0)) AS `qty` FROM `raw`.`lots`",
        },
    ];
    let base = python_spec("{}").expect("spec");
    let (from, to) = (
        ColumnType::Int,
        ColumnType::Decimal {
            precision: 20,
            scale: 0,
        },
    );
    for test_case in test_cases {
        let mut spec = base.clone();
        spec.warehouse = test_case.warehouse;
        spec.destination.schema = "raw".to_owned();
        spec.destination.table = "lots".to_owned();
        let sql_type = sql_adapter(test_case.warehouse)
            .render_loader_logical_type(&to)
            .sql;
        let change = (test_case.change)("qty".to_owned(), (from.clone(), to.clone()), sql_type);
        let mut table = blocked_table(&spec, Vec::new());
        table.schema.blocked = None;
        table.schema.action = TableAction::Alter(vec![change]);
        table.live = Some(vec![LiveColumn {
            name: "qty".to_owned(),
            column_type: from.clone(),
            fraction_digits: None,
            held_by: None,
        }]);
        let lines: Vec<String> = object_item(&table)
            .details
            .into_iter()
            .map(|detail| detail.text)
            .collect();
        assert_eq!(
            lines,
            vec![test_case.expected_line.to_owned()],
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_table_with_several_column_changes_when_printing_the_plan_then_each_line_names_only_its_own_statement_or_the_shared_rewrite()
 {
    let int = || ColumnType::Int;
    let numeric = || ColumnType::Decimal {
        precision: 20,
        scale: 0,
    };
    let test_cases = [
        ChangeGroupTestCase {
            description: "DuckDB alters each rebuilt column on its own, so each line names only its column",
            warehouse: Warehouse::DuckDb,
            live: vec![("a", int()), ("b", int())],
            changes: vec![
                rebuild(
                    "a".to_owned(),
                    (int(), ColumnType::Text),
                    "VARCHAR".to_owned(),
                ),
                rebuild(
                    "b".to_owned(),
                    (int(), ColumnType::Text),
                    "VARCHAR".to_owned(),
                ),
            ],
            expected_lines: vec![
                r#"rebuild  a int -> text (VARCHAR): ALTER TABLE "raw"."lots" ALTER COLUMN "a" TYPE VARCHAR"#,
                r#"rebuild  b int -> text (VARCHAR): ALTER TABLE "raw"."lots" ALTER COLUMN "b" TYPE VARCHAR"#,
            ],
        },
        ChangeGroupTestCase {
            description: "BigQuery's rebuilt columns share one rewrite, and an added column keeps its own statement",
            warehouse: Warehouse::BigQuery,
            live: vec![("a", int()), ("b", int())],
            changes: vec![
                added("c", ColumnType::Text, "STRING"),
                rebuild(
                    "a".to_owned(),
                    (int(), numeric()),
                    "NUMERIC(20,0)".to_owned(),
                ),
                rebuild(
                    "b".to_owned(),
                    (int(), numeric()),
                    "NUMERIC(20,0)".to_owned(),
                ),
            ],
            expected_lines: vec![
                "add column  c text -> STRING: ALTER TABLE `raw`.`lots` ADD COLUMN IF NOT EXISTS `c` STRING",
                "rebuild  a int -> decimal(20,0) (NUMERIC(20,0)): CREATE OR REPLACE TABLE `raw`.`lots` (`a` NUMERIC(20,0), `b` NUMERIC(20,0)) AS SELECT CAST(`a` AS NUMERIC(20,0)) AS `a`, CAST(`b` AS NUMERIC(20,0)) AS `b` FROM `raw`.`lots`",
                "rebuild  b int -> decimal(20,0) (NUMERIC(20,0)): CREATE OR REPLACE TABLE `raw`.`lots` (`a` NUMERIC(20,0), `b` NUMERIC(20,0)) AS SELECT CAST(`a` AS NUMERIC(20,0)) AS `a`, CAST(`b` AS NUMERIC(20,0)) AS `b` FROM `raw`.`lots`",
            ],
        },
        ChangeGroupTestCase {
            description: "Databricks names each added column's own statement",
            warehouse: Warehouse::Databricks,
            live: vec![("a", int())],
            changes: vec![
                added("c", ColumnType::Text, "STRING"),
                added("d", ColumnType::Text, "STRING"),
            ],
            expected_lines: vec![
                "add column  c text -> STRING: ALTER TABLE `raw`.`lots` ADD COLUMNS (`c` STRING)",
                "add column  d text -> STRING: ALTER TABLE `raw`.`lots` ADD COLUMNS (`d` STRING)",
            ],
        },
    ];
    let base = python_spec("{}").expect("spec");
    for test_case in test_cases {
        let mut spec = base.clone();
        spec.warehouse = test_case.warehouse;
        spec.destination.schema = "raw".to_owned();
        spec.destination.table = "lots".to_owned();
        let mut table = blocked_table(&spec, Vec::new());
        table.schema.blocked = None;
        table.schema.action = TableAction::Alter(test_case.changes);
        table.live = Some(
            test_case
                .live
                .into_iter()
                .map(|(name, column_type)| LiveColumn {
                    name: name.to_owned(),
                    column_type,
                    fraction_digits: None,
                    held_by: None,
                })
                .collect(),
        );
        let lines: Vec<String> = object_item(&table)
            .details
            .into_iter()
            .map(|detail| detail.text)
            .collect();
        assert_eq!(lines, test_case.expected_lines, "{}", test_case.description);
    }
}

#[test]
fn given_a_replace_table_when_creating_its_build_table_then_a_new_table_is_created_from_its_own_definition_and_an_existing_one_from_the_live_table()
 {
    let test_cases = [
        BuildCreateTestCase {
            description: "a new Snowflake table has no live table to copy, so its build table is created from the plan",
            warehouse: Warehouse::Snowflake,
            new_table: true,
            expected_statements: &[
                "EXECUTE IMMEDIATE 'BEGIN\nDESCRIBE SCHEMA \"RAW\";\nEXCEPTION\nWHEN STATEMENT_ERROR THEN\nCREATE SCHEMA IF NOT EXISTS \"RAW\";\nEND;'",
                r#"CREATE TABLE IF NOT EXISTS "RAW"."LOTS_BUILD" ("QTY" NUMBER(38,0))"#,
                r#"COMMENT ON TABLE "RAW"."LOTS_BUILD" IS 'Table t.'"#,
            ],
        },
        BuildCreateTestCase {
            description: "a new ClickHouse table's build table takes its engine and sorting key from the plan",
            warehouse: Warehouse::ClickHouse,
            new_table: true,
            expected_statements: &[
                "CREATE DATABASE IF NOT EXISTS `raw`",
                "CREATE TABLE IF NOT EXISTS `raw`.`lots_build` (`qty` Nullable(Int64)) ENGINE = MergeTree ORDER BY tuple()",
                "ALTER TABLE `raw`.`lots_build` MODIFY COMMENT 'Table t.'",
            ],
        },
        BuildCreateTestCase {
            description: "a new DuckDB table's build table is created as the table itself is",
            warehouse: Warehouse::DuckDb,
            new_table: true,
            expected_statements: &[
                r#"CREATE SCHEMA IF NOT EXISTS "raw""#,
                r#"CREATE TABLE IF NOT EXISTS "raw"."lots_build" ("qty" BIGINT)"#,
                r#"COMMENT ON TABLE "raw"."lots_build" IS 'Table t.'"#,
            ],
        },
        BuildCreateTestCase {
            description: "an existing Snowflake table's build table still copies the live table",
            warehouse: Warehouse::Snowflake,
            new_table: false,
            expected_statements: &[
                r#"CREATE OR REPLACE TABLE "RAW"."LOTS_BUILD" LIKE "RAW"."LOTS" COPY GRANTS"#,
            ],
        },
        BuildCreateTestCase {
            description: "an existing ClickHouse table's build table still copies the live table",
            warehouse: Warehouse::ClickHouse,
            new_table: false,
            expected_statements: &["CREATE TABLE `raw`.`lots_build` AS `raw`.`lots`"],
        },
    ];
    let base = python_spec("{}").expect("spec");
    for test_case in test_cases {
        let mut spec = base.clone();
        spec.warehouse = test_case.warehouse;
        spec.destination.schema = "raw".to_owned();
        spec.destination.table = "lots".to_owned();
        let mut table = blocked_table(&spec, Vec::new());
        table.schema.blocked = None;
        table.schema.action = TableAction::Create;
        table.mode = WriteMode::Replace;
        table.schema.write_columns = vec![DesiredColumn {
            name: "qty".to_owned(),
            column_type: ColumnType::Int,
            origin: ColumnOrigin::Source,
        }];
        let build = TableName {
            schema: "raw".to_owned(),
            table: "lots_build".to_owned(),
            ..spec.destination.clone()
        };
        let statements = create_build((&table, test_case.new_table), &build, (None, None));
        assert_eq!(
            statements, test_case.expected_statements,
            "{}",
            test_case.description
        );
    }
}
