//! The query contract every warehouse meets: exact types, everyday queries, parameters, deadline, cancel, catalog and read-only refusal.

use std::time::{Duration, Instant};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Int32Type, IntervalMonthDayNano, IntervalMonthDayNanoType, TimestampMicrosecondType,
};
use arrow_schema::{DataType, Field, IntervalUnit};
use futures_util::StreamExt;
use sqlload::query::constants::AS_TEXT_KEY;
use sqlload::query::errors::QueryError;
use sqlload::query::main::describe_table::describe_table;
use sqlload::query::main::list_schemas::list_schemas;
use sqlload::query::main::list_tables::list_tables;
use sqlload::query::main::query::query;
use sqlload::query::models::{CancelHandle, Param, QueryOptions, TableKind};

use crate::helpers::{
    BIGQUERY_LIVE, DATABRICKS_LIVE, bigquery_live, check_field, column, databricks_live,
    dates_and_times, duckdb, extended, first_error, first_value, list_of, map_of_text_to_int,
    on_warehouse, one_batch, pair, postgres, rows, run, run_async, shop_sql, sourced, text,
    without_numbers,
};
use crate::test_types::{
    AnswerTestCase, CatalogTestCase, Dialect, Open, ParameterRowTestCase, ParameterTestCase,
    StatementTestCase, TextCastTestCase, TypesTestCase, WriteTestCase,
};

/// Each warehouse the contract runs on, and how to set it up; the live ones only when `SQLLOAD_QUERY_LIVE` names them.
const WAREHOUSES: [(&str, Open); 4] = [
    ("Postgres 17 in a container", postgres),
    ("a DuckDB file", duckdb),
    (BIGQUERY_LIVE, bigquery_live),
    (DATABRICKS_LIVE, databricks_live),
];

#[test]
fn given_each_type_when_queried_then_it_keeps_its_exact_arrow_type() -> Result<(), String> {
    run_async(async {
        let test_cases = [
            TypesTestCase {
                description: "Postgres, zoned timestamps in the session's zone, set to Paris",
                open: postgres,
                expected_columns: dates_and_times("Europe/Paris")
                    .into_iter()
                    .chain([
                        sourced("n18", DataType::Decimal128(18, 2), "numeric(18,2)"),
                        sourced("n38", DataType::Decimal128(38, 10), "numeric(38,10)"),
                        sourced("n60", DataType::Decimal256(60, 5), "numeric(60,5)"),
                        text("nfree", "numeric"),
                        column("i8", DataType::Int64),
                        column("iv", DataType::Interval(IntervalUnit::MonthDayNano)),
                        list_of("arr", DataType::Int32),
                        pair("pair"),
                        extended("js", DataType::Utf8, "arrow.json"),
                        column("b", DataType::Boolean),
                        column("bin", DataType::Binary),
                        extended("u", DataType::FixedSizeBinary(16), "arrow.uuid"),
                        text("m", "money"),
                        text("ip", "inet"),
                    ])
                    .collect(),
                expected_values: &[
                    (
                        "n60",
                        "1234567890123456789012345678901234567890123456789012345.12345",
                    ),
                    (
                        "nfree",
                        "3.14159265358979323846264338327950288419716939937510",
                    ),
                    ("i8", "9223372036854775807"),
                    ("ip", "10.0.0.1"),
                ],
            },
            TypesTestCase {
                description: "DuckDB, zoned timestamps in UTC",
                open: duckdb,
                expected_columns: dates_and_times("UTC")
                    .into_iter()
                    .chain([
                        column("n18", DataType::Decimal128(18, 2)),
                        column("n38", DataType::Decimal128(38, 10)),
                        sourced("h", DataType::Decimal256(39, 0), "HUGEINT"),
                        sourced("uh", DataType::Decimal256(39, 0), "UHUGEINT"),
                        column("ub", DataType::UInt64),
                        column("iv", DataType::Interval(IntervalUnit::MonthDayNano)),
                        list_of("arr", DataType::Int32),
                        pair("pair"),
                        map_of_text_to_int("m"),
                        extended("js", DataType::Utf8, "arrow.json"),
                        column("b", DataType::Boolean),
                        column("bin", DataType::Binary),
                        extended("u", DataType::FixedSizeBinary(16), "arrow.uuid"),
                        text("ttz", "TIME WITH TIME ZONE"),
                        text("bits", "BIT"),
                    ])
                    .collect(),
                expected_values: &[
                    ("h", "170141183460469231731687303715884105727"),
                    ("uh", "340282366920938463463374607431768211455"),
                    ("ub", "18446744073709551615"),
                    ("ttz", "12:34:56+02"),
                    ("bits", "0101"),
                ],
            },
        ];
        for test_case in &test_cases {
            let Some(warehouse) = (test_case.open)().await? else {
                continue;
            };
            let (schema, batches) = run(
                &warehouse,
                "SELECT * FROM shop.kinds",
                &[],
                QueryOptions::default(),
            )
            .await
            .map_err(|error| format!("{}: {error}", test_case.description))?;
            assert_eq!(
                schema.fields().len(),
                test_case.expected_columns.len(),
                "{}",
                test_case.description
            );
            for (field, expected) in schema.fields().iter().zip(&test_case.expected_columns) {
                check_field(field, expected);
            }
            let batch = one_batch(batches);
            assert_eq!(batch.num_rows(), 2, "{}", test_case.description);
            for (index, column) in batch.columns().iter().enumerate() {
                assert!(
                    column.is_valid(0),
                    "{}: {} is null in the first row",
                    test_case.description,
                    schema.field(index).name()
                );
                assert!(
                    column.is_null(1),
                    "{}: {} is not null in the second row",
                    test_case.description,
                    schema.field(index).name()
                );
            }
            let shared_values = [
                ("d", "2026-03-04"),
                ("t", "12:34:56.789"),
                ("ts", "2026-03-04T05:06:07.123456"),
                ("n18", "12345.67"),
                ("n38", "1234567890123456789012345678.0123456789"),
                ("js", r#"{"a": 1}"#),
                ("b", "true"),
            ];
            for (name, expected_value) in shared_values.iter().chain(test_case.expected_values) {
                assert_eq!(
                    first_value(&batch, name)?,
                    *expected_value,
                    "{}: {name}",
                    test_case.description
                );
            }
            let column = |name: &str| {
                schema
                    .index_of(name)
                    .map(|index| batch.column(index))
                    .map_err(|error| error.to_string())
            };
            let tz = column("tz")?
                .as_primitive::<TimestampMicrosecondType>()
                .value(0);
            assert_eq!(
                tz, 1_772_593_567_000_000,
                "{}: the instant 2026-03-04 03:06:07 UTC",
                test_case.description
            );
            let interval = column("iv")?
                .as_primitive::<IntervalMonthDayNanoType>()
                .value(0);
            assert_eq!(
                interval,
                IntervalMonthDayNano::new(14, 3, 14_706_789_000_000),
                "{}",
                test_case.description
            );
            let list = column("arr")?.as_list::<i32>().value(0);
            let items: Vec<Option<i32>> = list.as_primitive::<Int32Type>().iter().collect();
            assert_eq!(
                items,
                vec![Some(1), None, Some(3)],
                "{}",
                test_case.description
            );
            let pair = column("pair")?.as_struct();
            assert_eq!(
                pair.column(0).as_primitive::<Int32Type>().value(0),
                7,
                "{}",
                test_case.description
            );
            assert_eq!(
                pair.column(1).as_string::<i32>().value(0),
                "seven",
                "{}",
                test_case.description
            );
            assert_eq!(
                column("bin")?.as_binary::<i32>().value(0),
                [1u8, 2],
                "{}",
                test_case.description
            );
            let uuid = column("u")?.as_fixed_size_binary().value(0).to_vec();
            assert_eq!(
                uuid,
                uuid::Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
                    .map_err(|error| error.to_string())?
                    .as_bytes()
                    .to_vec(),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_deadline_when_a_query_runs_past_it_then_the_server_cancels_it() -> Result<(), String> {
    run_async(async {
        let test_cases = [
            StatementTestCase {
                description: "Postgres, a statement that sleeps",
                open: postgres,
                sql: "SELECT pg_sleep(60)",
                expected_error: QueryError::DeadlineExceeded,
                expected_record: None,
            },
            StatementTestCase {
                description: "DuckDB, a long cross join",
                open: duckdb,
                sql: "SELECT sum(a.range * b.range) AS s FROM range(1000000000) a, range(1000) b",
                expected_error: QueryError::DeadlineExceeded,
                expected_record: None,
            },
            StatementTestCase {
                description: "live BigQuery, a long cross join, its job recorded as stopped",
                open: bigquery_live,
                sql: "SELECT COUNT(*) AS n FROM UNNEST(GENERATE_ARRAY(1, 1000000)) AS a CROSS JOIN UNNEST(GENERATE_ARRAY(1, 1000000)) AS b WHERE a + b = 0",
                expected_error: QueryError::DeadlineExceeded,
                expected_record: Some("DONE stopped"),
            },
            StatementTestCase {
                description: "live Databricks, a long cross join, its statement recorded as cancelled",
                open: databricks_live,
                sql: "SELECT count(*) AS n FROM range(1000000) AS a CROSS JOIN range(1000000) AS b WHERE a.id + b.id = -1",
                expected_error: QueryError::DeadlineExceeded,
                expected_record: Some("CANCELED"),
            },
        ];
        for test_case in &test_cases {
            let Some(warehouse) = (test_case.open)().await? else {
                continue;
            };
            let started = Instant::now();
            let options = QueryOptions {
                deadline: Some(Instant::now() + Duration::from_secs(4)),
                cancel: None,
            };
            let outcome = run(&warehouse, test_case.sql, &[], options).await;
            assert_eq!(
                outcome.err(),
                Some(test_case.expected_error.clone()),
                "{}",
                test_case.description
            );
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "{}: took {:?}",
                test_case.description,
                started.elapsed()
            );
            assert_eq!(
                warehouse
                    .observer
                    .ended(&shop_sql(&warehouse, test_case.sql))
                    .await
                    .map_err(|error| format!("{}: {error}", test_case.description))?
                    .as_deref(),
                test_case.expected_record,
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_a_cancel_mid_stream_when_cancelled_then_the_stream_and_statement_stop()
-> Result<(), String> {
    run_async(async {
        let test_cases = [
            StatementTestCase {
                description: "Postgres, a hundred million rows",
                open: postgres,
                sql: "SELECT g FROM generate_series(1, 100000000) g",
                expected_error: QueryError::Cancelled,
                expected_record: None,
            },
            StatementTestCase {
                description: "DuckDB, ten billion rows",
                open: duckdb,
                sql: "SELECT range AS g FROM range(10000000000)",
                expected_error: QueryError::Cancelled,
                expected_record: None,
            },
            StatementTestCase {
                description: "live BigQuery, a million rows, whose job has finished before its first batch",
                open: bigquery_live,
                sql: "SELECT a * 1000 + b AS g FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS a CROSS JOIN UNNEST(GENERATE_ARRAY(1, 1000)) AS b",
                expected_error: QueryError::Cancelled,
                expected_record: Some("DONE"),
            },
            StatementTestCase {
                description: "live Databricks, ten million rows, whose statement has finished before its first batch",
                open: databricks_live,
                sql: "SELECT id AS g FROM range(10000000)",
                expected_error: QueryError::Cancelled,
                expected_record: Some("SUCCEEDED"),
            },
        ];
        for test_case in &test_cases {
            let Some(warehouse) = (test_case.open)().await? else {
                continue;
            };
            let handle = CancelHandle::new();
            let options = QueryOptions {
                deadline: None,
                cancel: Some(handle.clone()),
            };
            let mut stream = query(
                &warehouse.connection,
                &shop_sql(&warehouse, test_case.sql),
                &[],
                options,
            )
            .await
            .map_err(|error| format!("{}: {error}", test_case.description))?;
            let first = stream
                .next()
                .await
                .ok_or_else(|| format!("{}: no first batch", test_case.description))?
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            assert!(first.num_rows() > 0, "{}", test_case.description);
            handle.cancel();
            assert_eq!(
                first_error(stream).await,
                Some(test_case.expected_error.clone()),
                "{}",
                test_case.description
            );
            assert_eq!(
                warehouse
                    .observer
                    .ended(&shop_sql(&warehouse, test_case.sql))
                    .await
                    .map_err(|error| format!("{}: {error}", test_case.description))?
                    .as_deref(),
                test_case.expected_record,
                "{}",
                test_case.description
            );
            let (_, batches) = run(&warehouse, "SELECT 1 AS one", &[], QueryOptions::default())
                .await
                .map_err(|error| {
                    format!(
                        "{}: the connection runs the next query: {error}",
                        test_case.description
                    )
                })?;
            assert_eq!(rows(&batches)[0][0], "1", "{}", test_case.description);
        }
        Ok(())
    })
}

#[test]
fn given_everyday_queries_when_run_then_they_answer() -> Result<(), String> {
    run_async(async {
        let test_cases = [
            AnswerTestCase {
                description: "sum, average and count of a decimal column",
                sql: "SELECT sum(amount) AS s, avg(amount) AS a, count(*) AS n FROM shop.orders",
                expected_rows: &[&["119.85", "4"]],
                expected_numbers: &[(0, 1, 29.9625)],
                dialects: &[Dialect {
                    warehouse: BIGQUERY_LIVE,
                    expected: (
                        "SELECT sum(amount) AS s, avg(amount) AS a, count(*) AS n FROM shop.orders",
                        &[&["119.850000000", "4"]],
                    ),
                }],
            },
            AnswerTestCase {
                description: "sum and average of an integer column",
                sql: "SELECT sum(order_id) AS s, avg(order_id) AS a FROM shop.orders",
                expected_rows: &[&["46"]],
                expected_numbers: &[(0, 1, 11.5)],
                dialects: &[],
            },
            AnswerTestCase {
                description: "rows grouped by month",
                sql: "SELECT date_trunc('month', placed_at) AS month, count(*) AS n FROM shop.orders GROUP BY 1 ORDER BY 1",
                expected_rows: &[
                    &["2026-01-01T00:00:00", "1"],
                    &["2026-02-01T00:00:00", "2"],
                    &["2026-03-01T00:00:00", "1"],
                ],
                expected_numbers: &[],
                dialects: &[
                    Dialect {
                        warehouse: BIGQUERY_LIVE,
                        expected: (
                            "SELECT DATETIME_TRUNC(placed_at, MONTH) AS month, count(*) AS n FROM shop.orders GROUP BY 1 ORDER BY 1",
                            &[
                                &["2026-01-01T00:00:00", "1"],
                                &["2026-02-01T00:00:00", "2"],
                                &["2026-03-01T00:00:00", "1"],
                            ],
                        ),
                    },
                    Dialect {
                        warehouse: DATABRICKS_LIVE,
                        expected: (
                            "SELECT date_trunc('month', placed_at) AS month, count(*) AS n FROM shop.orders GROUP BY 1 ORDER BY 1",
                            &[
                                &["2026-01-01T00:00:00Z", "1"],
                                &["2026-02-01T00:00:00Z", "2"],
                                &["2026-03-01T00:00:00Z", "1"],
                            ],
                        ),
                    },
                ],
            },
            AnswerTestCase {
                description: "a year extracted from a timestamp",
                sql: "SELECT extract(year FROM placed_at) AS y FROM shop.orders ORDER BY order_id LIMIT 1",
                expected_rows: &[&["2026"]],
                expected_numbers: &[],
                dialects: &[],
            },
            AnswerTestCase {
                description: "a join grouped by region",
                sql: "SELECT c.region, count(*) AS n, sum(o.amount) AS total FROM shop.orders o \
                      JOIN shop.customers c ON c.customer_id = o.customer_id GROUP BY c.region ORDER BY c.region",
                expected_rows: &[&["north", "3", "19.85"], &["south", "1", "100.00"]],
                expected_numbers: &[],
                dialects: &[Dialect {
                    warehouse: BIGQUERY_LIVE,
                    expected: (
                        "SELECT c.region, count(*) AS n, sum(o.amount) AS total FROM shop.orders o \
                         JOIN shop.customers c ON c.customer_id = o.customer_id GROUP BY c.region ORDER BY c.region",
                        &[
                            &["north", "3", "19.850000000"],
                            &["south", "1", "100.000000000"],
                        ],
                    ),
                }],
            },
        ];
        for (warehouse_name, open) in WAREHOUSES {
            let Some(warehouse) = open().await? else {
                continue;
            };
            for test_case in &test_cases {
                let shared = (test_case.sql, test_case.expected_rows);
                let (sql, expected_rows) =
                    *on_warehouse(warehouse_name, &shared, test_case.dialects);
                let shown = run(&warehouse, sql, &[], QueryOptions::default())
                    .await
                    .map(|(_, batches)| rows(&batches))
                    .map_err(|error| {
                        format!("{warehouse_name}: {}: {error}", test_case.description)
                    })?;
                let expected_rows: Vec<Vec<String>> = expected_rows
                    .iter()
                    .map(|row| row.iter().map(|cell| (*cell).to_owned()).collect())
                    .collect();
                assert_eq!(
                    without_numbers(&shown, test_case.expected_numbers),
                    expected_rows,
                    "{warehouse_name}: {}",
                    test_case.description
                );
                for (row, column, expected_number) in test_case.expected_numbers {
                    let number = shown[*row][*column].parse::<f64>().map_err(|error| {
                        format!("{warehouse_name}: {}: {error}", test_case.description)
                    })?;
                    assert_eq!(
                        number, *expected_number,
                        "{warehouse_name}: {}",
                        test_case.description
                    );
                }
            }
        }
        Ok(())
    })
}

#[test]
fn given_parameters_of_each_type_when_bound_then_they_read_back() -> Result<(), String> {
    run_async(async {
        let date = chrono::NaiveDate::from_ymd_opt(2026, 3, 4).ok_or("date")?;
        let time = chrono::NaiveTime::from_hms_milli_opt(12, 34, 56, 789).ok_or("time")?;
        let test_cases = [
            ParameterTestCase {
                description: "a boolean",
                sql: "SELECT $1 AS v",
                params: vec![Param::Bool(true)],
                expected_outcome: Ok(Some("true")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a signed integer",
                sql: "SELECT $1 AS v",
                params: vec![Param::Int64(-42)],
                expected_outcome: Ok(Some("-42")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "the largest unsigned integer",
                sql: "SELECT $1 AS v",
                params: vec![Param::UInt64(u64::MAX)],
                expected_outcome: Ok(Some("18446744073709551615")),
                dialects: vec![Dialect {
                    warehouse: BIGQUERY_LIVE,
                    expected: Ok(Some("18446744073709551615.000000000")),
                }],
            },
            ParameterTestCase {
                description: "a float",
                sql: "SELECT $1 AS v",
                params: vec![Param::Float64(1.5)],
                expected_outcome: Ok(Some("1.5")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a decimal",
                sql: "SELECT $1 AS v",
                params: vec![Param::Decimal("12.50".to_owned())],
                expected_outcome: Ok(Some("12.50")),
                dialects: vec![Dialect {
                    warehouse: BIGQUERY_LIVE,
                    expected: Ok(Some("12.500000000")),
                }],
            },
            ParameterTestCase {
                description: "text with a placeholder in it",
                sql: "SELECT $1 AS v",
                params: vec![Param::Text("héllo $1".to_owned())],
                expected_outcome: Ok(Some("héllo $1")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "bytes",
                sql: "SELECT $1 AS v",
                params: vec![Param::Bytes(vec![1, 2])],
                expected_outcome: Ok(Some("0102")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a date",
                sql: "SELECT $1 AS v",
                params: vec![Param::Date(date)],
                expected_outcome: Ok(Some("2026-03-04")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a time",
                sql: "SELECT $1 AS v",
                params: vec![Param::Time(time)],
                expected_outcome: Ok(Some("12:34:56.789")),
                dialects: vec![Dialect {
                    warehouse: DATABRICKS_LIVE,
                    expected: Ok(Some("12:34:56.789000")),
                }],
            },
            ParameterTestCase {
                description: "a timestamp",
                sql: "SELECT $1 AS v",
                params: vec![Param::Timestamp(date.and_time(time))],
                expected_outcome: Ok(Some("2026-03-04T12:34:56.789")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a zoned timestamp",
                sql: "SELECT $1 AS v",
                params: vec![Param::TimestampTz(date.and_time(time).and_utc())],
                expected_outcome: Ok(None),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "an interval",
                sql: "SELECT $1 AS v",
                params: vec![Param::Interval {
                    months: 1,
                    days: 2,
                    microseconds: 3,
                }],
                expected_outcome: Ok(None),
                dialects: vec![Dialect {
                    warehouse: DATABRICKS_LIVE,
                    expected: Err(QueryError::Sql {
                        message: "a Databricks interval holds months or days and time, not both; bind them as two parameters".to_owned(),
                        code: None,
                    }),
                }],
            },
            ParameterTestCase {
                description: "a null",
                sql: "SELECT $1 AS v",
                params: vec![Param::Null],
                expected_outcome: Ok(Some("NULL")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "two parameters in a filter",
                sql: "SELECT count(*) AS n FROM shop.orders WHERE customer_id = $1 AND amount > $2",
                params: vec![Param::Int64(1), Param::Decimal("5".to_owned())],
                expected_outcome: Ok(Some("2")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a placeholder in a string or comment",
                sql: "SELECT '$1' AS v -- $2\n",
                params: vec![],
                expected_outcome: Ok(Some("$1")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "a statement ending in a semicolon and a comment",
                sql: "SELECT $1 AS v; -- done",
                params: vec![Param::Int64(7)],
                expected_outcome: Ok(Some("7")),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "two statements are refused before either runs",
                sql: "SELECT $1 AS v; SELECT 2",
                params: vec![Param::Int64(1)],
                expected_outcome: Err(QueryError::Sql {
                    message: "a query runs one statement, and this SQL holds more than one"
                        .to_owned(),
                    code: None,
                }),
                dialects: vec![],
            },
            ParameterTestCase {
                description: "fewer parameters than placeholders",
                sql: "SELECT $1 AS a, $2 AS b",
                params: vec![Param::Int64(1)],
                expected_outcome: Err(QueryError::ParamCount {
                    expected: 2,
                    given: 1,
                }),
                dialects: vec![],
            },
        ];
        for (warehouse_name, open) in WAREHOUSES {
            let Some(warehouse) = open().await? else {
                continue;
            };
            for test_case in &test_cases {
                let outcome = run(
                    &warehouse,
                    test_case.sql,
                    &test_case.params,
                    QueryOptions::default(),
                )
                .await
                .map(|(_, batches)| rows(&batches)[0][0].clone());
                let on_this = on_warehouse(
                    warehouse_name,
                    &test_case.expected_outcome,
                    &test_case.dialects,
                );
                let shown = outcome.map(|value| on_this.clone().ok().flatten().map(|_| value));
                assert_eq!(
                    shown.as_ref().map(|value| value.as_deref()),
                    on_warehouse(
                        warehouse_name,
                        &test_case.expected_outcome,
                        &test_case.dialects
                    )
                    .as_ref()
                    .map(|value| *value),
                    "{warehouse_name}: {}: {:?}",
                    test_case.description,
                    test_case.params
                );
            }
        }
        Ok(())
    })
}

#[test]
fn given_untyped_parameters_among_the_columns_when_queried_then_every_column_returns()
-> Result<(), String> {
    run_async(async {
        let test_cases = [
            ParameterRowTestCase {
                description: "a bare parameter before typed ones",
                sql: "SELECT $1 AS id, $2 AS name, 3 AS after_it",
                params: vec![Param::Int64(7), Param::Text("seven".to_owned())],
                expected_row: &["7", "seven", "3"],
            },
            ParameterRowTestCase {
                description: "an expression over a parameter first",
                sql: "SELECT $1 + 0 AS id, 'x' AS after_it",
                params: vec![Param::Int64(7)],
                expected_row: &["7", "x"],
            },
        ];
        for (warehouse_name, open) in WAREHOUSES {
            let Some(warehouse) = open().await? else {
                continue;
            };
            for test_case in &test_cases {
                let shown = run(
                    &warehouse,
                    test_case.sql,
                    &test_case.params,
                    QueryOptions::default(),
                )
                .await
                .map(|(_, batches)| rows(&batches))
                .map_err(|error| format!("{warehouse_name}: {}: {error}", test_case.description))?;
                assert_eq!(
                    shown,
                    [test_case.expected_row],
                    "{warehouse_name}: {}",
                    test_case.description
                );
            }
        }
        Ok(())
    })
}

#[test]
fn given_a_parameter_beside_a_column_read_as_text_when_queried_on_duckdb_then_every_column_returns()
-> Result<(), String> {
    run_async(async {
        let test_cases = [ParameterRowTestCase {
            description: "a bare parameter beside a HUGEINT, which reads through a cast",
            sql: "SELECT $1 AS id, 1::HUGEINT AS h, 'x' AS after_it",
            params: vec![Param::Int64(7)],
            expected_row: &["7", "1", "x"],
        }];
        let Some(warehouse) = duckdb().await? else {
            return Err("the DuckDB file did not open".to_owned());
        };
        for test_case in &test_cases {
            let shown = run(
                &warehouse,
                test_case.sql,
                &test_case.params,
                QueryOptions::default(),
            )
            .await
            .map(|(_, batches)| rows(&batches))
            .map_err(|error| format!("{}: {error}", test_case.description))?;
            assert_eq!(shown, [test_case.expected_row], "{}", test_case.description);
        }
        Ok(())
    })
}

#[test]
fn given_the_catalog_when_described_then_it_matches_the_query_types() -> Result<(), String> {
    run_async(async {
        let tables = &[
            ("customers", TableKind::Table),
            ("kinds", TableKind::Table),
            ("orders", TableKind::Table),
        ];
        let test_cases = [
            CatalogTestCase {
                description: "Postgres 17 in a container",
                open: postgres,
                expected_tables: tables,
            },
            CatalogTestCase {
                description: "a DuckDB file",
                open: duckdb,
                expected_tables: tables,
            },
            CatalogTestCase {
                description: "live BigQuery, datasets in the connection's location",
                open: bigquery_live,
                expected_tables: tables,
            },
            CatalogTestCase {
                description: "live Databricks, schemas of the connection's catalog",
                open: databricks_live,
                expected_tables: tables,
            },
        ];
        for test_case in &test_cases {
            let Some(warehouse) = (test_case.open)().await? else {
                continue;
            };
            let schemas = list_schemas(&warehouse.connection)
                .await
                .map_err(|error| format!("{}: schemas: {error}", test_case.description))?;
            assert!(
                schemas.iter().any(|schema| schema.name == warehouse.shop),
                "{}: {schemas:?}",
                test_case.description
            );
            let tables = list_tables(&warehouse.connection, &warehouse.shop)
                .await
                .map_err(|error| format!("{}: tables: {error}", test_case.description))?;
            let names: Vec<(&str, TableKind)> = tables
                .iter()
                .map(|table| (table.name.as_str(), table.kind))
                .collect();
            assert_eq!(
                names, test_case.expected_tables,
                "{}",
                test_case.description
            );
            let described = describe_table(&warehouse.connection, &warehouse.shop, "kinds")
                .await
                .map_err(|error| format!("{}: describe: {error}", test_case.description))?;
            let (schema, _) = run(
                &warehouse,
                "SELECT * FROM shop.kinds",
                &[],
                QueryOptions::default(),
            )
            .await
            .map_err(|error| format!("{}: query: {error}", test_case.description))?;
            let queried: Vec<Field> = schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            assert_eq!(described.columns, queried, "{}", test_case.description);
        }
        Ok(())
    })
}

#[test]
fn given_a_statement_that_writes_when_run_then_it_is_refused() -> Result<(), String> {
    run_async(async {
        let test_cases = [
            WriteTestCase {
                description: "Postgres 17 in a container",
                open: postgres,
                statements: &[
                    "CREATE TABLE shop.written (i INTEGER)",
                    "INSERT INTO shop.customers VALUES (9, 'west')",
                ],
                several: &["SELECT 1 AS v; INSERT INTO shop.customers VALUES (9, 'west')"],
                expected_count: "3",
                expected_absent: &[],
            },
            WriteTestCase {
                description: "a DuckDB file, whose read-only mode alone lets files, attachments and settings be written",
                open: duckdb,
                statements: &[
                    "CREATE TABLE shop.written (i INTEGER)",
                    "INSERT INTO shop.customers VALUES (9, 'west')",
                    "COPY (SELECT 1) TO '/tmp/sqlload-query-written.csv'",
                    "ATTACH '/tmp/sqlload-query-written.duckdb' AS written (READ_WRITE)",
                    "SET GLOBAL threads = 1",
                    "INSTALL json",
                    "SELECT * FROM enable_logging(storage := 'file', storage_path := '/tmp/sqlload-query-written.log')",
                    "WITH p AS (SELECT * FROM enable_profiling(format := 'json', save_location := '/tmp/sqlload-query-written.json')) SELECT * FROM p",
                    "SELECT * FROM range(1), LATERAL (SELECT * FROM checkpoint())",
                ],
                several: &[
                    "SELECT CASE WHEN false THEN 'a' ELSE'\\' END; COPY (SELECT 42) TO '/tmp/sqlload-query-written.csv'; SELECT 1 --'",
                    "SELECT 1 AS x$a$; COPY (SELECT 42) TO '/tmp/sqlload-query-written.csv'; SELECT 2 AS y$a$",
                ],
                expected_count: "3",
                expected_absent: &[
                    "/tmp/sqlload-query-written.csv",
                    "/tmp/sqlload-query-written.duckdb",
                    "/tmp/sqlload-query-written.log",
                    "/tmp/sqlload-query-written.json",
                ],
            },
            WriteTestCase {
                description: "live BigQuery, refused by the dry run's statement type",
                open: bigquery_live,
                statements: &[
                    "CREATE TABLE shop.written (i INT64)",
                    "INSERT INTO shop.customers VALUES (9, 'west')",
                    "DELETE FROM shop.customers WHERE true",
                    "DROP TABLE shop.orders",
                ],
                several: &["SELECT 1 AS v; INSERT INTO shop.customers VALUES (9, 'west')"],
                expected_count: "3",
                expected_absent: &[],
            },
            WriteTestCase {
                description: "live Databricks, refused by the first keyword before anything is sent",
                open: databricks_live,
                statements: &[
                    "CREATE TABLE shop.written (i INT)",
                    "INSERT INTO shop.customers VALUES (9, 'west')",
                    "DELETE FROM shop.customers",
                    "DROP TABLE shop.orders",
                ],
                several: &["SELECT 1 AS v; INSERT INTO shop.customers VALUES (9, 'west')"],
                expected_count: "3",
                expected_absent: &[],
            },
        ];
        for test_case in &test_cases {
            for path in test_case.expected_absent {
                let _ = std::fs::remove_file(path);
            }
            let Some(warehouse) = (test_case.open)().await? else {
                continue;
            };
            for sql in test_case.statements {
                let outcome = run(&warehouse, sql, &[], QueryOptions::default()).await;
                assert!(
                    matches!(outcome, Err(QueryError::ReadOnly(_))),
                    "{}: {sql}: {outcome:?}",
                    test_case.description
                );
            }
            for sql in test_case.several {
                let outcome = run(&warehouse, sql, &[], QueryOptions::default()).await;
                assert_eq!(
                    outcome.err(),
                    Some(QueryError::Sql {
                        message: "a query runs one statement, and this SQL holds more than one"
                            .to_owned(),
                        code: None,
                    }),
                    "{}: {sql}",
                    test_case.description
                );
            }
            let (_, batches) = run(
                &warehouse,
                "SELECT count(*) AS n FROM shop.customers",
                &[],
                QueryOptions::default(),
            )
            .await
            .map_err(|error| format!("{}: count: {error}", test_case.description))?;
            assert_eq!(
                rows(&batches)[0][0],
                test_case.expected_count,
                "{}",
                test_case.description
            );
            for path in test_case.expected_absent {
                assert!(
                    !std::path::Path::new(path).exists(),
                    "{}: {path} was written",
                    test_case.description
                );
            }
        }
        Ok(())
    })
}

#[test]
fn given_a_column_read_as_text_when_the_statement_ends_in_a_comment_then_it_reads_back()
-> Result<(), String> {
    run_async(async {
        let test_cases = [
            TextCastTestCase {
                description: "Postgres: a row of NULLs is a row, not NULL",
                open: postgres,
                sql: "SELECT ROW(NULL, NULL) AS r; -- done",
                expected_value: "(,)",
                expected_as_text: true,
            },
            TextCastTestCase {
                description: "DuckDB: a HUGEINT widens past the comment",
                open: duckdb,
                sql: "SELECT 12::HUGEINT AS h; -- done",
                expected_value: "12",
                expected_as_text: false,
            },
            TextCastTestCase {
                description: "DuckDB: a user type keeps its own type's Arrow type",
                open: duckdb,
                sql: "SELECT 'happy'::shop.mood AS m",
                expected_value: "happy",
                expected_as_text: false,
            },
            TextCastTestCase {
                description: "DuckDB: a list of UUIDs reads as text",
                open: duckdb,
                sql: "SELECT [UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'] AS u;",
                expected_value: "[a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11]",
                expected_as_text: true,
            },
        ];
        for test_case in &test_cases {
            let Some(warehouse) = (test_case.open)().await? else {
                continue;
            };
            let (schema, batches) = run(&warehouse, test_case.sql, &[], QueryOptions::default())
                .await
                .map_err(|error| format!("{}: {error}", test_case.description))?;
            assert_eq!(
                rows(&batches)[0][0],
                test_case.expected_value,
                "{}",
                test_case.description
            );
            assert_eq!(
                schema.field(0).metadata().get(AS_TEXT_KEY).is_some(),
                test_case.expected_as_text,
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}
