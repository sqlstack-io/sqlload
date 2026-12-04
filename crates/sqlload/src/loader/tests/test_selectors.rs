use crate::column_types::models::Warehouse;
use crate::loader::_helpers::resolve::{ambiguous_selectors, spec_names};
use crate::loader::_helpers::sources::selected;
use crate::loader::models::{PlanOptions, TableSpec};
use crate::loader::tests::helpers::python_spec;
use crate::loader::tests::test_types::SelectorTestCase;

const AMBIGUOUS: &str = "--select RAW_SCORES names tables RAW_SCORES and raw_scores that differ only in case; select one by its source's schema.table";

#[test]
fn given_a_selector_spelling_a_table_in_another_case_when_selecting_then_the_warehouse_rules_decide()
-> Result<(), String> {
    let test_cases = [
        SelectorTestCase {
            description: "DuckDB: RAW_SCORES selects raw_scores",
            warehouse: Warehouse::DuckDb,
            tables: &["raw_scores", "raw_orders"],
            selector: "RAW_SCORES",
            expected_selected: &["raw_scores"],
            expected_problems: &[],
        },
        SelectorTestCase {
            description: "Snowflake: RAW_SCORES selects raw_scores, stored as RAW_SCORES",
            warehouse: Warehouse::Snowflake,
            tables: &["raw_scores", "raw_orders"],
            selector: "RAW_SCORES",
            expected_selected: &["raw_scores"],
            expected_problems: &[],
        },
        SelectorTestCase {
            description: "Snowflake: the exact spelling selects it as before",
            warehouse: Warehouse::Snowflake,
            tables: &["raw_scores", "raw_orders"],
            selector: "raw_scores",
            expected_selected: &["raw_scores"],
            expected_problems: &[],
        },
        SelectorTestCase {
            description: "Snowflake: a quoted mixed-case table is another object, not selected",
            warehouse: Warehouse::Snowflake,
            tables: &["Raw_Scores"],
            selector: "RAW_SCORES",
            expected_selected: &[],
            expected_problems: &[],
        },
        SelectorTestCase {
            description: "BigQuery: table names keep case, so another case selects nothing",
            warehouse: Warehouse::BigQuery,
            tables: &["raw_scores"],
            selector: "RAW_SCORES",
            expected_selected: &[],
            expected_problems: &[],
        },
        SelectorTestCase {
            description: "DuckDB: two tables differing only in case fail naming both, even with an exact match",
            warehouse: Warehouse::DuckDb,
            tables: &["raw_scores", "RAW_SCORES"],
            selector: "RAW_SCORES",
            expected_selected: &["raw_scores", "RAW_SCORES"],
            expected_problems: &[AMBIGUOUS],
        },
        SelectorTestCase {
            description: "Snowflake: raw_scores and RAW_SCORES are one stored name, so the selector is not ambiguous",
            warehouse: Warehouse::Snowflake,
            tables: &["raw_scores", "RAW_SCORES"],
            selector: "RAW_SCORES",
            expected_selected: &["raw_scores", "RAW_SCORES"],
            expected_problems: &[],
        },
    ];
    for test_case in test_cases {
        let mut specs: Vec<TableSpec> = Vec::new();
        for table in test_case.tables {
            let mut spec = python_spec("{}")?;
            spec.destination.table = (*table).to_owned();
            spec.warehouse = test_case.warehouse;
            specs.push(spec);
        }
        let options = PlanOptions {
            select: vec![test_case.selector.to_owned()],
            ..PlanOptions::default()
        };
        let picked: Vec<&str> = specs
            .iter()
            .filter(|spec| selected(&options, ("s", &spec_names(spec), Some(spec.warehouse))))
            .map(|spec| spec.destination.table.as_str())
            .collect();
        assert_eq!(
            picked, test_case.expected_selected,
            "{}",
            test_case.description
        );
        assert_eq!(
            ambiguous_selectors(&options, &specs),
            test_case.expected_problems,
            "{}",
            test_case.description
        );
    }
    Ok(())
}
