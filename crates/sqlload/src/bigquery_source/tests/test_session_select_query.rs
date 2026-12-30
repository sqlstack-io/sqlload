use std::collections::BTreeMap;

use serde_json::json;

use crate::bigquery_source::_helpers::caller::session_select_query;
use crate::bigquery_source::_helpers::type_map::source_column;
use crate::bigquery_source::main::read_columns::read_columns;
use crate::bigquery_source::models::BigQueryReadRequest;
use crate::bigquery_source::tests::test_types::SessionSelectTestCase;
use crate::column_types::models::ColumnType;
use crate::postgres_source::models::SourceTable;
use crate::row_batches::models::NonFinite;

#[test]
fn given_a_column_a_client_could_give_another_way_when_a_session_reads_it_then_the_query_selects_it_as_the_storage_read_api_sends_it()
 {
    let test_cases = [
        SessionSelectTestCase {
            description: "a NUMERIC is selected as it is, arriving as decimal128(38, 9)",
            field: json!({"name": "v", "type": "NUMERIC", "precision": "38", "scale": "9"}),
            pinned: None,
            expected_query: "SELECT `v` FROM `p.marts.orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a BIGNUMERIC within 38 digits is selected as it is, arriving as decimal256",
            field: json!({"name": "v", "type": "BIGNUMERIC", "precision": "38", "scale": "2"}),
            pinned: None,
            expected_query: "SELECT `v` FROM `p.marts.orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a JSON column is its JSON text, as the Storage Read API sends it",
            field: json!({"name": "v", "type": "JSON"}),
            pinned: None,
            expected_query: "SELECT TO_JSON_STRING(`v`) AS `v` FROM `p.marts.orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a GEOGRAPHY is its WKT text",
            field: json!({"name": "v", "type": "GEOGRAPHY"}),
            pinned: None,
            expected_query: "SELECT ST_ASTEXT(`v`) AS `v` FROM `p.marts.orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "an INTERVAL pinned as text is its canonical text",
            field: json!({"name": "v", "type": "INTERVAL"}),
            pinned: Some(ColumnType::Text),
            expected_query: "SELECT CAST(`v` AS STRING) AS `v` FROM `p.marts.orders` WHERE `v` IS NOT NULL",
        },
        SessionSelectTestCase {
            description: "a record is selected as it is, arriving as nested Arrow the source turns into JSON",
            field: json!({"name": "v", "type": "RECORD", "fields": [{"name": "a", "type": "INT64"}]}),
            pinned: None,
            expected_query: "SELECT `v` FROM `p.marts.orders` WHERE `v` IS NOT NULL",
        },
    ];
    for test_case in test_cases {
        let table = SourceTable {
            schema: "marts".to_owned(),
            name: "orders".to_owned(),
            columns: vec![source_column(&test_case.field)],
            primary_key: Vec::new(),
            indexed_columns: Vec::new(),
            estimated_rows: -1,
            estimated_bytes: 0,
            split_pages: None,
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
        let request = BigQueryReadRequest {
            table: &table,
            sql: None,
            columns: &columns,
            filter: Some("`v` IS NOT NULL"),
            filtered: false,
            nonfinite: NonFinite::Refuse,
        };
        assert_eq!(
            session_select_query("p", &request),
            test_case.expected_query,
            "{}",
            test_case.description
        );
    }
}
