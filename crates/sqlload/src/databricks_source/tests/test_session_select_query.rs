use std::collections::BTreeMap;

use crate::column_types::models::ColumnType;
use crate::databricks_source::_helpers::caller::session_select_query;
use crate::databricks_source::_helpers::type_map::source_column;
use crate::databricks_source::main::read_columns::read_columns;
use crate::databricks_source::models::DatabricksReadRequest;
use crate::databricks_source::tests::test_types::SessionSelectTestCase;
use crate::postgres_source::models::SourceTable;
use crate::row_batches::models::NonFinite;

#[test]
fn given_a_column_a_connector_could_give_another_way_when_a_session_reads_it_then_the_query_selects_it_as_a_databricks_source_does_or_an_interval_as_a_number_it_converts_back_from()
 {
    let test_cases = [
        SessionSelectTestCase {
            description: "a DECIMAL(38, 9) is selected as it is, arriving as decimal128(38, 9)",
            sql_type: "decimal(38,9)",
            pinned: None,
            expected_query: "SELECT `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a MAP is selected as it is, arriving as the nested Arrow the Statement Execution API sends",
            sql_type: "map<string,int>",
            pinned: None,
            expected_query: "SELECT `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a STRUCT is selected as it is",
            sql_type: "struct<a:int,b:string>",
            pinned: None,
            expected_query: "SELECT `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "an ARRAY is selected as it is",
            sql_type: "array<bigint>",
            pinned: None,
            expected_query: "SELECT `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a VARIANT is selected as it is, as a databricks source selects it",
            sql_type: "variant",
            pinned: None,
            expected_query: "SELECT `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a DAY TO SECOND interval pinned as text is its total seconds to the microsecond, arriving as decimal128(38, 6)",
            sql_type: "interval day to second",
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(CAST(`v` AS INTERVAL SECOND) AS DECIMAL(38,6)) AS `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "an HOUR interval is its total seconds too, whatever its fields",
            sql_type: "interval hour",
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(CAST(`v` AS INTERVAL SECOND) AS DECIMAL(38,6)) AS `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a MINUTE TO SECOND interval is its total seconds",
            sql_type: "interval minute to second",
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(CAST(`v` AS INTERVAL SECOND) AS DECIMAL(38,6)) AS `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a YEAR TO MONTH interval pinned as text is its total months, arriving as int32",
            sql_type: "interval year to month",
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(CAST(`v` AS INTERVAL MONTH) AS INT) AS `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a MONTH interval is its total months",
            sql_type: "interval month",
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(CAST(`v` AS INTERVAL MONTH) AS INT) AS `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a YEAR interval is its total months too",
            sql_type: "interval year",
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(CAST(`v` AS INTERVAL MONTH) AS INT) AS `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a timestamp is selected as it is, arriving as microseconds",
            sql_type: "timestamp",
            pinned: None,
            expected_query: "SELECT `v` FROM `main`.`sales`.`orders` WHERE `v` IS NOT NULL",
        },
    ];
    for test_case in test_cases {
        let table = SourceTable {
            split_pages: None,
            schema: "sales".to_owned(),
            name: "orders".to_owned(),
            columns: vec![source_column("v", test_case.sql_type, true)],
            primary_key: Vec::new(),
            indexed_columns: Vec::new(),
            estimated_rows: -1,
            estimated_bytes: -1,
            comment: None,
            listed_keys: Vec::new(),
            other_location: None,
        };
        let pinned: BTreeMap<String, ColumnType> = test_case
            .pinned
            .clone()
            .map(|pinned| ("v".to_owned(), pinned))
            .into_iter()
            .collect();
        let columns = read_columns(&table, &pinned)
            .unwrap_or_else(|problems| panic!("{}: {problems:?}", test_case.description));
        let request = DatabricksReadRequest {
            table: &table,
            sql: None,
            columns: &columns,
            filter: Some("`v` IS NOT NULL"),
            nonfinite: NonFinite::Refuse,
        };
        assert_eq!(
            session_select_query("main", &request),
            test_case.expected_query,
            "{}",
            test_case.description
        );
    }
}
