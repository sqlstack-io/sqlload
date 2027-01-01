//! The query contract's live cases, run by hand on a real warehouse when `SQLLOAD_QUERY_LIVE` names it (`bigquery`, `databricks`, or both, comma-separated); skipped otherwise. They read no tables and create nothing.

use std::time::Duration;

use arrow_schema::{DataType, Field, Fields, IntervalUnit, TimeUnit};
use sqlload::query::errors::QueryError;
use sqlload::query::models::Param;
use std::sync::Arc;

use crate::helpers::{
    live_answer, live_bigquery_warehouse, live_databricks_warehouse, live_expected, run_async,
};
use crate::test_types::LiveTestCase;

#[test]
fn given_live_bigquery_when_queried_then_rows_keep_their_order_and_exact_types()
-> Result<(), String> {
    let test_cases = [
        LiveTestCase {
            description: "an ORDER BY query returning an INTERVAL and a GEOGRAPHY keeps its order, the interval exact and the geography as WKT",
            sql: "SELECT n, MAKE_INTERVAL(n, 0, 2, 3) AS i, ST_GEOGPOINT(n, 2) AS g FROM UNNEST([3, 1, 2]) AS n ORDER BY n DESC",
            params: Vec::new(),
            deadline: None,
            expected_answer: Ok((
                vec![
                    DataType::Int64,
                    DataType::Interval(IntervalUnit::MonthDayNano),
                    DataType::Utf8,
                ],
                vec![
                    vec!["3", "36 mons 2 days 3 hours", "POINT(3 2)"],
                    vec!["2", "24 mons 2 days 3 hours", "POINT(2 2)"],
                    vec!["1", "12 mons 2 days 3 hours", "POINT(1 2)"],
                ],
            )),
        },
        LiveTestCase {
            description: "parameters bind as named parameters and read back",
            sql: "SELECT $1 AS a, $2 AS b, $3 AS c, $4 AS d",
            params: vec![
                Param::Int64(-7),
                Param::Text("o'k".to_owned()),
                Param::Date(chrono::NaiveDate::from_ymd_opt(2026, 3, 4).ok_or("date")?),
                Param::Decimal("12.50".to_owned()),
            ],
            deadline: None,
            expected_answer: Ok((
                vec![
                    DataType::Int64,
                    DataType::Utf8,
                    DataType::Date32,
                    DataType::Decimal128(38, 9),
                ],
                vec![vec!["-7", "o'k", "2026-03-04", "12.500000000"]],
            )),
        },
        LiveTestCase {
            description: "a query running past its deadline ends with the deadline's error",
            sql: "SELECT COUNT(*) FROM UNNEST(GENERATE_ARRAY(1, 1000000)) AS a CROSS JOIN UNNEST(GENERATE_ARRAY(1, 1000000)) AS b WHERE a + b = 0",
            params: Vec::new(),
            deadline: Some(Duration::from_secs(3)),
            expected_answer: Err(QueryError::DeadlineExceeded),
        },
    ];
    run_async(async {
        let Some(warehouse) = live_bigquery_warehouse().await? else {
            return Ok(());
        };
        for test_case in &test_cases {
            assert_eq!(
                live_answer(&warehouse, test_case).await,
                live_expected(&test_case.expected_answer),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}

#[test]
fn given_live_databricks_when_queried_then_rows_keep_their_order_and_exact_types()
-> Result<(), String> {
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ])),
            false,
        )),
        false,
    );
    let test_cases = [
        LiveTestCase {
            description: "intervals, a decimal, an array, a map, a struct, a variant and a timestamp without zone keep their exact types, filtered by a parameter and in order",
            sql: "SELECT n, INTERVAL '1-2' YEAR TO MONTH AS ym, make_dt_interval(n, 3, 0, 1.5) AS dt, CAST(n * 1.25 AS DECIMAL(10,2)) AS d, array(n, NULL) AS arr, map('k', n) AS m, named_struct('a', n, 'b', 'x') AS s, parse_json('{\"a\": 1}') AS v, TIMESTAMP_NTZ'2026-01-02 03:04:05' AS ntz FROM VALUES (3), (1), (2) AS t(n) WHERE n >= $1 ORDER BY n DESC",
            params: vec![Param::Int64(2)],
            deadline: None,
            expected_answer: Ok((
                vec![
                    DataType::Int32,
                    DataType::Interval(IntervalUnit::YearMonth),
                    DataType::Duration(TimeUnit::Microsecond),
                    DataType::Decimal128(10, 2),
                    DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
                    map,
                    DataType::Struct(Fields::from(vec![
                        Field::new("a", DataType::Int32, true),
                        Field::new("b", DataType::Utf8, true),
                    ])),
                    DataType::Utf8,
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                ],
                vec![
                    vec![
                        "3",
                        "1 years 2 mons",
                        "PT270001.5S",
                        "3.75",
                        "[3, NULL]",
                        "{k: 3}",
                        "{a: 3, b: x}",
                        "{\"a\":1}",
                        "2026-01-02T03:04:05",
                    ],
                    vec![
                        "2",
                        "1 years 2 mons",
                        "PT183601.5S",
                        "2.50",
                        "[2, NULL]",
                        "{k: 2}",
                        "{a: 2, b: x}",
                        "{\"a\":1}",
                        "2026-01-02T03:04:05",
                    ],
                ],
            )),
        },
        LiveTestCase {
            description: "parameters bind as named markers and read back, a time as text",
            sql: "SELECT $1 AS a, $2 AS b, $3 AS c, $4 AS t",
            params: vec![
                Param::Int64(-7),
                Param::Text("o'k".to_owned()),
                Param::Date(chrono::NaiveDate::from_ymd_opt(2026, 3, 4).ok_or("date")?),
                Param::Time(chrono::NaiveTime::from_hms_opt(12, 34, 56).ok_or("time")?),
            ],
            deadline: None,
            expected_answer: Ok((
                vec![
                    DataType::Int64,
                    DataType::Utf8,
                    DataType::Date32,
                    DataType::Utf8,
                ],
                vec![vec!["-7", "o'k", "2026-03-04", "12:34:56.000000"]],
            )),
        },
        LiveTestCase {
            description: "a write is refused before anything is sent",
            sql: "INSERT INTO nowhere VALUES (1)",
            params: Vec::new(),
            deadline: None,
            expected_answer: Err(QueryError::ReadOnly(
                "a Databricks query starts with SELECT, WITH, VALUES, TABLE or FROM".to_owned(),
            )),
        },
        LiveTestCase {
            description: "a query running past its deadline ends with the deadline's error",
            sql: "SELECT count(*) FROM range(1000000) AS a CROSS JOIN range(1000000) AS b WHERE a.id + b.id = -1",
            params: Vec::new(),
            deadline: Some(Duration::from_secs(4)),
            expected_answer: Err(QueryError::DeadlineExceeded),
        },
    ];
    run_async(async {
        let Some(warehouse) = live_databricks_warehouse().await? else {
            return Ok(());
        };
        for test_case in &test_cases {
            assert_eq!(
                live_answer(&warehouse, test_case).await,
                live_expected(&test_case.expected_answer),
                "{}",
                test_case.description
            );
        }
        Ok(())
    })
}
