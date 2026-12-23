use crate::adapters::session::models::Primitive;
use crate::adapters::session::tests::arrow_helpers::{
    arrow_source_failure, arrow_source_loads, arrow_source_refusal, session_read_checks,
};
use crate::adapters::session::tests::helpers::owned;
use crate::adapters::session::tests::test_types::{
    ArrowSessionCallsTestCase, ArrowSessionFailureTestCase, ArrowSessionSourceTestCase,
    BigQueryGlobDatasetTestCase, DatabricksIntervalTestCase, DatabricksNestedTestCase,
    EmptyReadColumnsTestCase, SessionReadCheckTestCase,
};
use crate::bigquery_source::tests::helpers::glob_dataset_load;
use crate::column_types::models::Warehouse;
use crate::databricks_source::tests::helpers::{
    databricks_interval_texts, databricks_nested_texts, decimal_seconds, duration_micros,
    int_months, interval_months, list_with_null, map_with_null_value, nested_scalars, nested_times,
    struct_with_null_field,
};

const FIRST: (i64, &str, &str) = (1, "1.000000000", "2026-01-01 00:00:00");
const SECOND: (i64, &str, &str) = (2, "2.000000000", "2026-01-02 00:00:00");
const THIRD: (i64, &str, &str) = (3, "3.000000000", "2026-01-03 00:00:00");

const EMPTY_WINDOW: &str = "the session's query returned no rows for the window from 2026-01-02";

const EMPTY_READ: &str = "the session's query returned no rows, and this load would remove raw.shop__orders's rows; nothing was written. Set allow_empty = true";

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

#[test]
fn given_a_nested_databricks_column_when_a_session_reads_it_then_it_loads_as_the_same_json_as_through_a_databricks_source()
 {
    let test_cases = [
        DatabricksNestedTestCase {
            description: "a STRUCT keeps a NULL field as null, and a NULL struct is NULL",
            sql_type: "struct<a:int,b:int>",
            array: struct_with_null_field,
            expected_texts: &[Some("{\"a\":null,\"b\":1}"), None],
        },
        DatabricksNestedTestCase {
            description: "nested timestamps keep their microseconds, a zoned one in UTC with Z, and a date is its ISO text",
            sql_type: "struct<t:timestamp,n:timestamp_ntz,d:date>",
            array: nested_times,
            expected_texts: &[Some(
                "{\"t\":\"2026-01-02T03:04:05.123456Z\",\"n\":\"2026-01-02T03:04:05.123456\",\"d\":\"2026-01-02\"}",
            )],
        },
        DatabricksNestedTestCase {
            description: "nested binary is its hex, a decimal its exact text, and floats JSON numbers",
            sql_type: "struct<bin:binary,dec:decimal(10,2),dbl:double,f:float>",
            array: nested_scalars,
            expected_texts: &[Some(
                "{\"bin\":\"deadbeef\",\"dec\":\"12.34\",\"dbl\":1.5,\"f\":0.25}",
            )],
        },
        DatabricksNestedTestCase {
            description: "a MAP keeps a NULL value as null",
            sql_type: "map<string,int>",
            array: map_with_null_value,
            expected_texts: &[Some("{\"x\":1,\"y\":null}")],
        },
        DatabricksNestedTestCase {
            description: "an ARRAY keeps a NULL element as null, and an empty one is []",
            sql_type: "array<int>",
            array: list_with_null,
            expected_texts: &[Some("[1,null,3]"), Some("[]")],
        },
    ];
    for test_case in test_cases {
        let (through_session, native) =
            databricks_nested_texts(test_case.sql_type, test_case.array)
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

#[test]
fn given_a_bigquery_session_source_with_a_glob_dataset_when_loading_then_it_lists_the_datasets_of_the_session_s_location_or_is_refused_without_one()
 {
    let test_cases = [
        BigQueryGlobDatasetTestCase {
            description: "without a location the source is refused, naming the pattern and the fix, and lists nothing",
            location: None,
            expected_error: Some(
                "an include pattern whose dataset is a glob (sh*) lists the datasets of one location, and the caller's BigQuery session names none: set location in the session's options, or name each dataset in include",
            ),
            expected_queries: &[],
        },
        BigQueryGlobDatasetTestCase {
            description: "with location EU the datasets are listed from region-eu",
            location: Some("EU"),
            expected_error: None,
            expected_queries: &[
                "SELECT schema_name FROM `shop-project`.`region-eu`.INFORMATION_SCHEMA.SCHEMATA ORDER BY schema_name",
            ],
        },
    ];
    for test_case in test_cases {
        let (failed, queries) = glob_dataset_load(test_case.location)
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            failed.is_some(),
            test_case.expected_error.is_some(),
            "{}: {failed:?}",
            test_case.description
        );
        assert!(
            failed
                .clone()
                .unwrap_or_default()
                .contains(test_case.expected_error.unwrap_or_default()),
            "{}: {failed:?}",
            test_case.description
        );
        assert_eq!(
            queries,
            owned(test_case.expected_queries),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_session_read_when_it_returns_no_rows_or_not_the_rows_its_client_reports_then_a_write_that_would_lose_rows_fails_and_the_table_keeps_them()
 {
    let test_cases = [
        SessionReadCheckTestCase {
            description: "a read of fewer rows than its client says the result holds fails, and replace leaves the table as it was",
            loads: &[
                ("write_strategy = \"replace\"", &[FIRST, SECOND], None),
                ("write_strategy = \"replace\"", &[THIRD], Some(2)),
            ],
            expected_errors: &[
                "",
                "the session's client says the query returned 2 rows, but SQLLoad read 1 from the files it wrote; nothing was published",
            ],
            expected_rows: &[
                "1:1.000000000:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
            ],
        },
        SessionReadCheckTestCase {
            description: "a merge without a cursor commits whole, so a short read publishes none of its rows",
            loads: &[
                (
                    "write_strategy = \"merge\"\nunique_key = [\"id\"]",
                    &[FIRST],
                    None,
                ),
                (
                    "write_strategy = \"merge\"\nunique_key = [\"id\"]",
                    &[SECOND, THIRD],
                    Some(3),
                ),
            ],
            expected_errors: &[
                "",
                "the session's client says the query returned 3 rows, but SQLLoad read 2",
            ],
            expected_rows: &["1:1.000000000:2026-01-01 00:00:00"],
        },
        SessionReadCheckTestCase {
            description: "a read of more rows than its client says the result holds fails too, as the files aren't the result it counted",
            loads: &[
                ("write_strategy = \"replace\"", &[FIRST, SECOND], None),
                (
                    "write_strategy = \"replace\"",
                    &[FIRST, SECOND, THIRD],
                    Some(2),
                ),
            ],
            expected_errors: &[
                "",
                "the session's client says the query returned 2 rows, but SQLLoad read 3",
            ],
            expected_rows: &[
                "1:1.000000000:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
            ],
        },
        SessionReadCheckTestCase {
            description: "an empty read under replace fails, and the table keeps its rows",
            loads: &[
                ("write_strategy = \"replace\"", &[FIRST, SECOND], None),
                ("write_strategy = \"replace\"", &[], None),
            ],
            expected_errors: &["", EMPTY_READ],
            expected_rows: &[
                "1:1.000000000:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
            ],
        },
        SessionReadCheckTestCase {
            description: "allow_empty lets an empty read empty the table under replace",
            loads: &[
                ("write_strategy = \"replace\"", &[FIRST], None),
                (
                    "write_strategy = \"replace\"\nallow_empty = true",
                    &[],
                    None,
                ),
            ],
            expected_errors: &["", ""],
            expected_rows: &[],
        },
        SessionReadCheckTestCase {
            description: "an empty read under a cursor delete_insert fails, as its range would delete rows the read never saw",
            loads: &[
                (
                    "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
                    &[FIRST, SECOND],
                    None,
                ),
                (
                    "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
                    &[],
                    None,
                ),
            ],
            expected_errors: &["", EMPTY_READ],
            expected_rows: &[
                "1:1.000000000:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
            ],
        },
        SessionReadCheckTestCase {
            description: "a sparse batch_size backfill of a cursor delete_insert loads: each quiet window after the first reads no rows and holds none in the table, so its delete removes nothing",
            loads: &[
                (
                    "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
                    &[FIRST, SECOND],
                    None,
                ),
                (
                    "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"\nbatch_size = \"1d\"",
                    &[SECOND],
                    None,
                ),
            ],
            expected_errors: &["", ""],
            expected_rows: &[
                "1:1.000000000:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
            ],
        },
        SessionReadCheckTestCase {
            description: "a batch_size window that reads no rows while the table holds rows in its range fails, naming the window, before its delete removes them",
            loads: &[
                (
                    "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
                    &[FIRST, SECOND],
                    None,
                ),
                (
                    "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"\nbatch_size = \"1d\"",
                    &[],
                    None,
                ),
            ],
            expected_errors: &["", EMPTY_WINDOW],
            expected_rows: &[
                "1:1.000000000:2026-01-01 00:00:00",
                "2:2.000000000:2026-01-02 00:00:00",
            ],
        },
        SessionReadCheckTestCase {
            description: "an empty incremental append loads nothing and succeeds",
            loads: &[
                (
                    "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
                    &[FIRST],
                    None,
                ),
                (
                    "write_strategy = \"append\"\ncursor_column = \"updated_at\"",
                    &[],
                    None,
                ),
            ],
            expected_errors: &["", ""],
            expected_rows: &["1:1.000000000:2026-01-01 00:00:00"],
        },
        SessionReadCheckTestCase {
            description: "an empty read under a keyed delete_insert replaces no key and succeeds",
            loads: &[
                (
                    "write_strategy = \"delete_insert\"\nreplace_key = [\"id\"]",
                    &[FIRST],
                    None,
                ),
                (
                    "write_strategy = \"delete_insert\"\nreplace_key = [\"id\"]",
                    &[],
                    None,
                ),
            ],
            expected_errors: &["", ""],
            expected_rows: &["1:1.000000000:2026-01-01 00:00:00"],
        },
        SessionReadCheckTestCase {
            description: "an empty first read under replace creates the table, as there are no rows to lose",
            loads: &[("write_strategy = \"replace\"", &[], None)],
            expected_errors: &[""],
            expected_rows: &[],
        },
    ];

    for test_case in test_cases {
        let result = session_read_checks(("SELECT 1", test_case.loads));

        let (errors, recounts, rows, _) =
            result.unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        assert_eq!(
            recounts,
            vec![0; test_case.loads.len()],
            "{}: no load runs its query again to count it",
            test_case.description
        );
        assert_eq!(
            errors.len(),
            test_case.expected_errors.len(),
            "{}",
            test_case.description
        );
        for (error, expected) in errors.iter().zip(test_case.expected_errors) {
            assert_eq!(
                error.is_empty(),
                expected.is_empty(),
                "{}: {error}",
                test_case.description
            );
            assert!(
                error.contains(expected),
                "{}: {error}",
                test_case.description
            );
        }
        assert_eq!(
            rows,
            owned(test_case.expected_rows),
            "{}",
            test_case.description
        );
    }
}

#[test]
fn given_a_table_another_tool_made_when_an_empty_session_read_is_refused_then_its_columns_stay_as_they_were()
 {
    const EXISTING: &str = "CREATE SCHEMA raw; CREATE TABLE raw.shop__orders (id BIGINT, amount DECIMAL(38,9), updated_at TIMESTAMP); INSERT INTO raw.shop__orders VALUES (1, 1, '2026-01-01')";
    const AS_MADE: &[&str] = &["id BIGINT", "amount DECIMAL(38,9)", "updated_at TIMESTAMP"];
    let test_cases = [
        EmptyReadColumnsTestCase {
            description: "a refused cursor delete_insert adds no _sqlload_ columns",
            settings: "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
            served: &[],
            expected_error: EMPTY_READ,
            expected_columns: AS_MADE,
            expected_count: 1,
        },
        EmptyReadColumnsTestCase {
            description: "a refused replace adds no _sqlload_ columns",
            settings: "write_strategy = \"replace\"",
            served: &[],
            expected_error: EMPTY_READ,
            expected_columns: AS_MADE,
            expected_count: 1,
        },
        EmptyReadColumnsTestCase {
            description: "a replace that reads rows builds its table with the planned changes and swaps it in",
            settings: "write_strategy = \"replace\"",
            served: &[FIRST, SECOND],
            expected_error: "",
            expected_columns: &[
                "id BIGINT",
                "amount DECIMAL(38,9)",
                "updated_at TIMESTAMP WITH TIME ZONE",
                "_sqlload_load_id VARCHAR",
                "_sqlload_loaded_at TIMESTAMP WITH TIME ZONE",
            ],
            expected_count: 2,
        },
        EmptyReadColumnsTestCase {
            description: "a cursor delete_insert that reads rows changes the table at its first commit, then loads them",
            settings: "write_strategy = \"delete_insert\"\ncursor_column = \"updated_at\"",
            served: &[FIRST, SECOND],
            expected_error: "",
            expected_columns: &[
                "id BIGINT",
                "amount DECIMAL(38,9)",
                "updated_at TIMESTAMP WITH TIME ZONE",
                "_sqlload_load_id VARCHAR",
                "_sqlload_loaded_at TIMESTAMP WITH TIME ZONE",
            ],
            expected_count: 2,
        },
    ];
    for test_case in test_cases {
        let load = [(test_case.settings, test_case.served, None)];
        let (errors, _, rows, columns) = session_read_checks((EXISTING, &load))
            .unwrap_or_else(|error| panic!("{}: {error}", test_case.description));
        let error = errors.concat();
        assert_eq!(
            error.is_empty(),
            test_case.expected_error.is_empty(),
            "{}: {error}",
            test_case.description
        );
        assert!(
            error.contains(test_case.expected_error),
            "{}: {error}",
            test_case.description
        );
        assert_eq!(
            (columns, rows.len()),
            (owned(test_case.expected_columns), test_case.expected_count),
            "{}",
            test_case.description
        );
    }
}
