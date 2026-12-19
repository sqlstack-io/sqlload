use crate::adapters::session::models::Primitive;
use crate::adapters::session::tests::helpers::{
    arrow_source_failure, arrow_source_loads, arrow_source_refusal, owned,
};
use crate::adapters::session::tests::test_types::{
    ArrowSessionCallsTestCase, ArrowSessionFailureTestCase, ArrowSessionSourceTestCase,
    DatabricksIntervalTestCase,
};
use crate::column_types::models::Warehouse;
use crate::databricks_source::tests::helpers::{
    databricks_interval_texts, decimal_seconds, duration_micros, int_months, interval_months,
};

#[test]
fn given_a_bigquery_or_databricks_session_source_when_loading_then_each_read_is_one_query_its_client_writes_as_arrow()
 {
    let test_cases = [
        ArrowSessionSourceTestCase {
            description: "a full BigQuery read selects the whole table, its decimal at full precision",
            warehouse: Warehouse::BigQuery,
            settings: "write_strategy = \"replace\"",
            served: &[&[
                (
                    1,
                    "12345678901234567890123456789.123456789",
                    "2026-01-01 00:00:00",
                ),
                (2, "-0.000000001", "2026-01-02 00:00:00"),
            ]],
            expected_queries: &[
                "SELECT `id`, `amount`, `updated_at` FROM `shop-project.shop.orders`",
            ],
            expected_rows: &[
                "1:12345678901234567890123456789.123456789:2026-01-01 00:00:00",
                "2:-0.000000001:2026-01-02 00:00:00",
            ],
        },
        ArrowSessionSourceTestCase {
            description: "a BigQuery cursor window's second read selects only rows past the destination's maximum cursor, exclusive",
            warehouse: Warehouse::BigQuery,
            settings: "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
            served: &[
                &[
                    (
                        1,
                        "12345678901234567890123456789.123456789",
                        "2026-01-01 00:00:00",
                    ),
                    (2, "-0.000000001", "2026-01-02 00:00:00"),
                ],
                &[(3, "3.500000000", "2026-01-03 00:00:00")],
            ],
            expected_queries: &[
                "SELECT `id`, `amount`, `updated_at` FROM `shop-project.shop.orders`",
                "SELECT `id`, `amount`, `updated_at` FROM `shop-project.shop.orders` WHERE `updated_at` > '2026-01-02 00:00:00.000000+00'",
            ],
            expected_rows: &[
                "1:12345678901234567890123456789.123456789:2026-01-01 00:00:00",
                "2:-0.000000001:2026-01-02 00:00:00",
                "3:3.500000000:2026-01-03 00:00:00",
            ],
        },
        ArrowSessionSourceTestCase {
            description: "a BigQuery merge's lookback starts its window that far before the maximum, inclusive",
            warehouse: Warehouse::BigQuery,
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"\ncursor_column = \"updated_at\"\nlookback = \"1d\"",
            served: &[
                &[
                    (
                        1,
                        "12345678901234567890123456789.123456789",
                        "2026-01-01 00:00:00",
                    ),
                    (2, "-0.000000001", "2026-01-02 00:00:00"),
                ],
                &[
                    (2, "2.000000000", "2026-01-02 00:00:00"),
                    (3, "3.500000000", "2026-01-03 00:00:00"),
                ],
            ],
            expected_queries: &[
                "SELECT `id`, `amount`, `updated_at` FROM `shop-project.shop.orders`",
                "SELECT `id`, `amount`, `updated_at` FROM `shop-project.shop.orders` WHERE `updated_at` >= '2026-01-01 00:00:00.000000+00'",
            ],
            expected_rows: &[
                "1:12345678901234567890123456789.123456789:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
                "3:3.500000000:2026-01-03 00:00:00",
            ],
        },
        ArrowSessionSourceTestCase {
            description: "a full Databricks read selects the whole table, its decimal at full precision",
            warehouse: Warehouse::Databricks,
            settings: "write_strategy = \"replace\"",
            served: &[&[
                (
                    1,
                    "12345678901234567890123456789.123456789",
                    "2026-01-01 00:00:00",
                ),
                (2, "-0.000000001", "2026-01-02 00:00:00"),
            ]],
            expected_queries: &["SELECT `id`, `amount`, `updated_at` FROM `main`.`shop`.`orders`"],
            expected_rows: &[
                "1:12345678901234567890123456789.123456789:2026-01-01 00:00:00",
                "2:-0.000000001:2026-01-02 00:00:00",
            ],
        },
        ArrowSessionSourceTestCase {
            description: "a Databricks cursor window's second read selects only rows past the destination's maximum cursor, exclusive",
            warehouse: Warehouse::Databricks,
            settings: "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
            served: &[
                &[
                    (
                        1,
                        "12345678901234567890123456789.123456789",
                        "2026-01-01 00:00:00",
                    ),
                    (2, "-0.000000001", "2026-01-02 00:00:00"),
                ],
                &[(3, "3.500000000", "2026-01-03 00:00:00")],
            ],
            expected_queries: &[
                "SELECT `id`, `amount`, `updated_at` FROM `main`.`shop`.`orders`",
                "SELECT `id`, `amount`, `updated_at` FROM `main`.`shop`.`orders` WHERE `updated_at` > '2026-01-02 00:00:00.000000+00'",
            ],
            expected_rows: &[
                "1:12345678901234567890123456789.123456789:2026-01-01 00:00:00",
                "2:-0.000000001:2026-01-02 00:00:00",
                "3:3.500000000:2026-01-03 00:00:00",
            ],
        },
        ArrowSessionSourceTestCase {
            description: "a Databricks merge's lookback starts its window that far before the maximum, inclusive",
            warehouse: Warehouse::Databricks,
            settings: "write_strategy = \"merge\"\nunique_key = \"id\"\ncursor_column = \"updated_at\"\nlookback = \"1d\"",
            served: &[
                &[
                    (
                        1,
                        "12345678901234567890123456789.123456789",
                        "2026-01-01 00:00:00",
                    ),
                    (2, "-0.000000001", "2026-01-02 00:00:00"),
                ],
                &[
                    (2, "2.000000000", "2026-01-02 00:00:00"),
                    (3, "3.500000000", "2026-01-03 00:00:00"),
                ],
            ],
            expected_queries: &[
                "SELECT `id`, `amount`, `updated_at` FROM `main`.`shop`.`orders`",
                "SELECT `id`, `amount`, `updated_at` FROM `main`.`shop`.`orders` WHERE `updated_at` >= '2026-01-01 00:00:00.000000+00'",
            ],
            expected_rows: &[
                "1:12345678901234567890123456789.123456789:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
                "3:3.500000000:2026-01-03 00:00:00",
            ],
        },
    ];
    for test_case in test_cases {
        let (queries, rows) =
            arrow_source_loads(test_case.warehouse, test_case.settings, test_case.served)
                .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (queries, rows),
            (
                owned(test_case.expected_queries),
                owned(test_case.expected_rows)
            ),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_bigquery_or_databricks_session_source_read_that_fails_when_loading_then_the_folder_the_session_wrote_into_is_removed()
 {
    let test_cases = [
        ArrowSessionFailureTestCase {
            description: "a BigQuery query_arrow that fails after writing its file fails the table and leaves no folder",
            warehouse: Warehouse::BigQuery,
            expected_error: "refused for the test after writing",
        },
        ArrowSessionFailureTestCase {
            description: "a Databricks query_arrow that fails after writing its file fails the table and leaves no folder",
            warehouse: Warehouse::Databricks,
            expected_error: "refused for the test after writing",
        },
    ];
    for test_case in test_cases {
        let error = arrow_source_failure(test_case.warehouse)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert!(
            error.contains(test_case.expected_error),
            "{}: {error}",
            test_case.description
        );
    }
}

#[test]
fn given_a_bigquery_or_databricks_session_without_query_arrow_when_checking_or_planning_a_session_source_then_it_is_refused_naming_the_call()
 {
    let test_cases = [
        ArrowSessionCallsTestCase {
            description: "a BigQuery session with bigquery_api and query_arrow is checked and planned",
            warehouse: Warehouse::BigQuery,
            supports: &[Primitive::BigQueryApi, Primitive::QueryArrow],
            expected_problem: None,
        },
        ArrowSessionCallsTestCase {
            description: "a BigQuery session without query_arrow is refused by debug and the plan, naming the call",
            warehouse: Warehouse::BigQuery,
            supports: &[Primitive::BigQueryApi, Primitive::LoadParquet],
            expected_problem: Some(
                "a bigquery session is read as a source only when it implements query_arrow",
            ),
        },
        ArrowSessionCallsTestCase {
            description: "a Databricks session with query_arrow is checked and planned",
            warehouse: Warehouse::Databricks,
            supports: &[Primitive::NamedRows, Primitive::QueryArrow],
            expected_problem: None,
        },
        ArrowSessionCallsTestCase {
            description: "a Databricks session without query_arrow is refused by debug and the plan, naming the call",
            warehouse: Warehouse::Databricks,
            supports: &[Primitive::NamedRows, Primitive::VolumeFiles],
            expected_problem: Some(
                "a databricks session is read as a source only when it implements query_arrow",
            ),
        },
    ];
    for test_case in test_cases {
        let (checked, planned) = arrow_source_refusal(test_case.warehouse, test_case.supports)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        for (step, problem) in [("debug", checked), ("plan", planned)] {
            assert_eq!(
                problem.is_some(),
                test_case.expected_problem.is_some(),
                "{} ({step}): {problem:?}",
                test_case.description
            );
            assert!(
                problem
                    .clone()
                    .unwrap_or_default()
                    .contains(test_case.expected_problem.unwrap_or_default()),
                "{} ({step}): {problem:?}",
                test_case.description
            );
        }
    }
}

#[test]
fn given_a_pinned_databricks_interval_when_a_session_reads_it_then_it_loads_as_through_a_databricks_source()
 {
    let test_cases = [
        DatabricksIntervalTestCase {
            description: "a DAY TO SECOND interval loads as a duration's ISO 8601 text: '1 02:03:04.5', '-0 00:00:01', a negative half second, a microsecond, zero and NULL",
            sql_type: "interval day to second",
            arrays: (decimal_seconds, duration_micros),
            values: &[
                Some(93_784_500_000),
                Some(-1_000_000),
                Some(-1_500_000),
                Some(1),
                Some(0),
                None,
            ],
            expected_texts: &[
                Some("PT93784.5S"),
                Some("-PT1S"),
                Some("-PT1.5S"),
                Some("PT0.000001S"),
                Some("P0D"),
                None,
            ],
        },
        DatabricksIntervalTestCase {
            description: "an HOUR interval loads as its total seconds: '30', '-1' and NULL",
            sql_type: "interval hour",
            arrays: (decimal_seconds, duration_micros),
            values: &[Some(108_000_000_000), Some(-3_600_000_000), None],
            expected_texts: &[Some("PT108000S"), Some("-PT3600S"), None],
        },
        DatabricksIntervalTestCase {
            description: "a YEAR TO MONTH interval loads as years and months, a negative one with whole years rounded down: '1-2', '-0-1', '-1-0', zero and NULL",
            sql_type: "interval year to month",
            arrays: (int_months, interval_months),
            values: &[Some(14), Some(-1), Some(-12), Some(0), None],
            expected_texts: &[
                Some("1 years 2 mons"),
                Some("-1 years 11 mons"),
                Some("-1 years 0 mons"),
                Some("0 years 0 mons"),
                None,
            ],
        },
        DatabricksIntervalTestCase {
            description: "a MONTH interval loads as years and months: '30' and NULL",
            sql_type: "interval month",
            arrays: (int_months, interval_months),
            values: &[Some(30), None],
            expected_texts: &[Some("2 years 6 mons"), None],
        },
        DatabricksIntervalTestCase {
            description: "a YEAR interval loads as years and months: '3'",
            sql_type: "interval year",
            arrays: (int_months, interval_months),
            values: &[Some(36)],
            expected_texts: &[Some("3 years 0 mons")],
        },
    ];
    for test_case in test_cases {
        let (through_session, native) =
            databricks_interval_texts(test_case.sql_type, test_case.values, test_case.arrays)
                .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            (
                through_session
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                native.iter().map(Option::as_deref).collect::<Vec<_>>()
            ),
            (
                test_case.expected_texts.to_vec(),
                test_case.expected_texts.to_vec()
            ),
            "{}",
            test_case.description
        );
    }
}
