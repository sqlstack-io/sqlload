//! BigQuery table types as kinds, and names as quoted identifiers.

use crate::query::_helpers::bigquery::catalog::{kind, quoted};
use crate::query::models::TableKind;
use crate::query::tests::test_types::{KindTestCase, QuotedTestCase};

#[test]
fn given_a_bigquery_table_type_when_read_then_it_is_the_matching_kind() {
    let test_cases = [
        KindTestCase {
            description: "a table",
            type_name: "TABLE",
            expected_kind: TableKind::Table,
        },
        KindTestCase {
            description: "a snapshot reads as a table",
            type_name: "SNAPSHOT",
            expected_kind: TableKind::Table,
        },
        KindTestCase {
            description: "a view",
            type_name: "VIEW",
            expected_kind: TableKind::View,
        },
        KindTestCase {
            description: "a materialized view",
            type_name: "MATERIALIZED_VIEW",
            expected_kind: TableKind::MaterializedView,
        },
        KindTestCase {
            description: "an external table",
            type_name: "EXTERNAL",
            expected_kind: TableKind::ForeignTable,
        },
    ];
    for test_case in &test_cases {
        assert_eq!(
            kind(test_case.type_name),
            test_case.expected_kind,
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_name_when_quoted_then_backticks_and_backslashes_are_escaped() {
    let test_cases = [
        QuotedTestCase {
            description: "a project id with dashes",
            name: "my-project",
            expected_quoted: "`my-project`",
        },
        QuotedTestCase {
            description: "a backtick and a backslash",
            name: "a`b\\c",
            expected_quoted: "`a\\`b\\\\c`",
        },
    ];
    for test_case in &test_cases {
        assert_eq!(
            quoted(test_case.name),
            test_case.expected_quoted,
            "{}",
            test_case.description
        );
    }
}
