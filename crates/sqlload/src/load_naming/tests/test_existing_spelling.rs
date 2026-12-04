use crate::column_types::models::Warehouse;
use crate::load_naming::main::ambiguous_spellings::ambiguous_spellings;
use crate::load_naming::main::existing_spelling::existing_spelling;
use crate::load_naming::tests::test_types::ExistingSpellingTestCase;

#[test]
fn given_a_tables_columns_differing_from_a_source_column_in_case_when_naming_it_then_the_warehouses_rules_choose_or_it_is_refused()
 {
    let test_cases = [
        ExistingSpellingTestCase {
            description: "Postgres: an unquoted order already there is the column, not the quoted \"Order\" before it",
            warehouse: Warehouse::Postgres,
            existing: &["Order", "order"],
            source: "order",
            named: "order",
            expected_spelling: None,
            expected_ambiguous: &[],
        },
        ExistingSpellingTestCase {
            description: "Postgres: ORDER matching \"Order\" and \"oRDER\", neither spelled as it nor named so, is refused naming both",
            warehouse: Warehouse::Postgres,
            existing: &["Order", "oRDER"],
            source: "ORDER",
            named: "order",
            expected_spelling: None,
            expected_ambiguous: &["Order", "oRDER"],
        },
        ExistingSpellingTestCase {
            description: "Postgres: the one quoted \"Order\" loads under its spelling",
            warehouse: Warehouse::Postgres,
            existing: &["Order"],
            source: "ORDER",
            named: "order",
            expected_spelling: Some("Order"),
            expected_ambiguous: &[],
        },
        ExistingSpellingTestCase {
            description: "DuckDB: a column reached in another case keeps its stored spelling",
            warehouse: Warehouse::DuckDb,
            existing: &["ID"],
            source: "id",
            named: "id",
            expected_spelling: Some("ID"),
            expected_ambiguous: &[],
        },
        ExistingSpellingTestCase {
            description: "BigQuery: a column reached in another case loads as named, as before",
            warehouse: Warehouse::BigQuery,
            existing: &["Id"],
            source: "id",
            named: "id",
            expected_spelling: None,
            expected_ambiguous: &[],
        },
        ExistingSpellingTestCase {
            description: "Snowflake: iD matching \"Id\" and ID, neither spelled as it, is refused naming both",
            warehouse: Warehouse::Snowflake,
            existing: &["Id", "ID"],
            source: "iD",
            named: "i_d",
            expected_spelling: None,
            expected_ambiguous: &["Id", "ID"],
        },
    ];
    for test_case in test_cases {
        let existing: Vec<String> = test_case
            .existing
            .iter()
            .map(|name| (*name).to_owned())
            .collect();
        let rules = (&existing[..], Some(test_case.warehouse));
        assert_eq!(
            (
                existing_spelling(rules, test_case.source, test_case.named),
                ambiguous_spellings(rules, test_case.source, test_case.named),
            ),
            (
                test_case.expected_spelling,
                test_case.expected_ambiguous.to_vec()
            ),
            "{}",
            test_case.description
        );
    }
}
