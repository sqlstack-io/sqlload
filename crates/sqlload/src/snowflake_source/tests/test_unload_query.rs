use std::collections::BTreeMap;

use crate::column_types::models::ColumnType;
use crate::snowflake_source::_helpers::catalog::folded_table;
use crate::snowflake_source::_helpers::unload_query::unload_query;
use crate::snowflake_source::main::read_columns::read_columns;
use crate::snowflake_source::models::UnloadRequest;
use crate::snowflake_source::tests::helpers::{column, events};
use crate::snowflake_source::tests::test_types::{FoldedColumnsTestCase, UnloadQueryTestCase};

#[test]
fn given_a_table_or_query_when_unloading_then_each_column_is_selected_by_its_snowflake_spelling_under_its_loaded_name()
 {
    let test_cases = [
        UnloadQueryTestCase {
            description: "a table is read by name, timestamps as microseconds, filtered",
            sql: None,
            filter: Some("\"SEEN_AT\" >= '2026-11-01'"),
            pinned: &[],
            expected_query: Ok(
                "SELECT \"EVENT_ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"MixedCase\" AS \"SQLLOAD_COLUMN_2\", \
DATE_PART(EPOCH_MICROSECOND, \"SEEN_AT\")::NUMBER(18,0) AS \"SQLLOAD_COLUMN_3\" \
FROM \"MARTS\".\"EVENTS\" WHERE \"SEEN_AT\" >= '2026-11-01'",
            ),
        },
        UnloadQueryTestCase {
            description: "a query is the FROM, without its semicolon, closed after a trailing comment",
            sql: Some("  SELECT * FROM MARTS.EVENTS -- all of it\n;"),
            filter: None,
            pinned: &[("seen_at", ColumnType::Date)],
            expected_query: Ok(
                "SELECT \"EVENT_ID\"::NUMBER(19,0) AS \"SQLLOAD_COLUMN_1\", \"MixedCase\" AS \"SQLLOAD_COLUMN_2\", \
CONVERT_TIMEZONE('UTC', \"SEEN_AT\")::DATE AS \"SQLLOAD_COLUMN_3\" \
FROM (SELECT * FROM MARTS.EVENTS -- all of it\n)",
            ),
        },
        UnloadQueryTestCase {
            description: "a pin the column cannot take names the column",
            sql: None,
            filter: None,
            pinned: &[("MixedCase", ColumnType::TimestampTz)],
            expected_query: Err(vec![
                "MixedCase has type VARCHAR(10), which cannot be read as timestamp_tz",
            ]),
        },
    ];
    let table = events();
    for test_case in test_cases {
        let pinned: BTreeMap<String, ColumnType> = test_case
            .pinned
            .iter()
            .map(|(name, pinned)| ((*name).to_owned(), pinned.clone()))
            .collect();
        let query = read_columns(&table, &pinned).and_then(|columns| {
            unload_query(&UnloadRequest {
                database: None,
                table: &table,
                sql: test_case.sql,
                columns: &columns,
                filter: test_case.filter,
                batch_rows: 1,
            })
            .map_err(|error| vec![error])
        });
        assert_eq!(
            query,
            test_case
                .expected_query
                .map(str::to_owned)
                .map_err(|problems| problems.into_iter().map(str::to_owned).collect()),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_session_that_folds_quoted_names_when_planning_a_read_then_a_column_another_shadows_is_refused_by_name()
 {
    let refused = "Event_Id: the session sets QUOTED_IDENTIFIERS_IGNORE_CASE, where \"Event_Id\" and another column of the table both name EVENT_ID, so SQLLoad can't read \"Event_Id\" apart from it; rename one of the two, or read the table in a session that doesn't set the parameter";
    let test_cases = [
        FoldedColumnsTestCase {
            description: "a session that doesn't fold reads both columns of a case-only pair",
            folds: false,
            pinned: &[],
            expected_columns: Ok(4),
        },
        FoldedColumnsTestCase {
            description: "a folding session refuses the pair's mixed-case column, and reads the upper-case one and a mixed-case name no other column shares",
            folds: true,
            pinned: &[],
            expected_columns: Err(vec![refused]),
        },
        FoldedColumnsTestCase {
            description: "a pin on the shadowed column doesn't make it readable",
            folds: true,
            pinned: &[("Event_Id", ColumnType::Int)],
            expected_columns: Err(vec![refused]),
        },
    ];
    for test_case in test_cases {
        let mut table = events();
        table
            .columns
            .push(column("Event_Id", None, "NUMBER(18,0)", ColumnType::Int));
        let table = [std::convert::identity, folded_table][usize::from(test_case.folds)](table);
        assert_eq!(
            read_columns(
                &table,
                &test_case
                    .pinned
                    .iter()
                    .map(|(name, pinned)| ((*name).to_owned(), pinned.clone()))
                    .collect(),
            )
            .map(|columns| columns.len()),
            test_case
                .expected_columns
                .map_err(|problems| problems.into_iter().map(str::to_owned).collect()),
            "{}",
            test_case.description
        );
    }
}
