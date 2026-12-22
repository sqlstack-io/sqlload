use crate::adapters::dispatch::main::dialect::sql_adapter::sql_adapter;
use crate::column_types::models::{ColumnType, Warehouse};
use crate::loader::_helpers::render::object_item;
use crate::loader::_helpers::table_plan::blocked_table;
use crate::loader::tests::helpers::{python_spec, rebuild, widen};
use crate::loader::tests::test_types::ChangeStatementTestCase;
use crate::schema_plan::models::{LiveColumn, TableAction};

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
