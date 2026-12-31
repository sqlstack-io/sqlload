//! The query contract every warehouse meets: exact types, everyday queries, parameters, deadline, cancel, catalog and read-only refusal.

use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, IntervalMonthDayNano, IntervalMonthDayNanoType};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};
use futures_util::StreamExt;
use sqlload::query::constants::{AS_TEXT_KEY, EXTENSION_NAME_KEY, SOURCE_TYPE_KEY};
use sqlload::query::errors::QueryError;
use sqlload::query::main::describe_table::describe_table;
use sqlload::query::main::list_schemas::list_schemas;
use sqlload::query::main::list_tables::list_tables;
use sqlload::query::main::query::query;
use sqlload::query::models::{CancelHandle, Param, QueryOptions, TableKind};

use crate::helpers::{Kind, Warehouse, rows, run, warehouse};

/// A column's expected Arrow type and, where it has one, the source type its metadata names and whether it is text.
struct Expected {
    name: &'static str,
    data_type: DataType,
    source: Option<&'static str>,
    as_text: bool,
    extension: Option<&'static str>,
}

fn column(name: &'static str, data_type: DataType) -> Expected {
    Expected {
        name,
        data_type,
        source: None,
        as_text: false,
        extension: None,
    }
}

fn text(name: &'static str, source: &'static str) -> Expected {
    Expected {
        name,
        data_type: DataType::Utf8,
        source: Some(source),
        as_text: true,
        extension: None,
    }
}

fn sourced(name: &'static str, data_type: DataType, source: &'static str) -> Expected {
    Expected {
        source: Some(source),
        ..column(name, data_type)
    }
}

fn extended(name: &'static str, data_type: DataType, extension: &'static str) -> Expected {
    Expected {
        extension: Some(extension),
        ..column(name, data_type)
    }
}

fn list_of(data_type: DataType) -> DataType {
    DataType::List(Field::new("item", data_type, true).into())
}

fn micros() -> TimeUnit {
    TimeUnit::Microsecond
}

/// What `shop.kinds` reads as on `kind`.
fn expected_kinds(kind: Kind) -> Vec<Expected> {
    let pair = DataType::Struct(
        vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]
        .into(),
    );
    let common = vec![
        column("d", DataType::Date32),
        column("t", DataType::Time64(micros())),
        column("ts", DataType::Timestamp(micros(), None)),
        column(
            "tz",
            DataType::Timestamp(micros(), Some(zone(kind).into())),
        ),
    ];
    let rest = match kind {
        Kind::Postgres => vec![
            sourced("n18", DataType::Decimal128(18, 2), "numeric(18,2)"),
            sourced("n38", DataType::Decimal128(38, 10), "numeric(38,10)"),
            sourced("n60", DataType::Decimal256(60, 5), "numeric(60,5)"),
            text("nfree", "numeric"),
            column("i8", DataType::Int64),
            column("iv", DataType::Interval(IntervalUnit::MonthDayNano)),
            column("arr", list_of(DataType::Int32)),
            column("pair", pair),
            extended("js", DataType::Utf8, "arrow.json"),
            column("b", DataType::Boolean),
            column("by", DataType::Binary),
            extended("u", DataType::FixedSizeBinary(16), "arrow.uuid"),
            text("m", "money"),
            text("ip", "inet"),
        ],
        Kind::DuckDb => vec![
            column("n18", DataType::Decimal128(18, 2)),
            column("n38", DataType::Decimal128(38, 10)),
            sourced("h", DataType::Decimal256(39, 0), "HUGEINT"),
            sourced("uh", DataType::Decimal256(39, 0), "UHUGEINT"),
            column("ub", DataType::UInt64),
            column("iv", DataType::Interval(IntervalUnit::MonthDayNano)),
            column("arr", list_of(DataType::Int32)),
            column("pair", pair),
            column("m", map_of_text_to_int()),
            extended("js", DataType::Utf8, "arrow.json"),
            column("b", DataType::Boolean),
            column("by", DataType::Binary),
            extended("u", DataType::FixedSizeBinary(16), "arrow.uuid"),
            text("ttz", "TIME WITH TIME ZONE"),
            text("bits", "BIT"),
        ],
    };
    common.into_iter().chain(rest).collect()
}

fn map_of_text_to_int() -> DataType {
    DataType::Map(
        Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Int32, true),
                ]
                .into(),
            ),
            false,
        )
        .into(),
        false,
    )
}

/// The zone a warehouse's zoned timestamps carry: the session's, set to Paris on Postgres.
fn zone(kind: Kind) -> &'static str {
    match kind {
        Kind::Postgres => "Europe/Paris",
        Kind::DuckDb => "UTC",
    }
}

fn check_field(field: &Field, expected: &Expected) {
    assert_eq!(field.name(), expected.name);
    let data_type = match (field.data_type(), &expected.data_type) {
        (DataType::Map(actual, _), DataType::Map(..)) => {
            DataType::Map(actual.clone(), false)
        }
        (actual, _) => actual.clone(),
    };
    if let (DataType::Map(..), DataType::Map(..)) = (&data_type, &expected.data_type) {
        assert!(matches!(field.data_type(), DataType::Map(..)), "{}", expected.name);
    } else if let (DataType::Struct(actual), DataType::Struct(wanted)) =
        (&data_type, &expected.data_type)
    {
        let names = |fields: &arrow_schema::Fields| {
            fields
                .iter()
                .map(|field| (field.name().clone(), field.data_type().clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(names(actual), names(wanted), "{}", expected.name);
    } else if let (DataType::List(actual), DataType::List(wanted)) =
        (&data_type, &expected.data_type)
    {
        assert_eq!(actual.data_type(), wanted.data_type(), "{}", expected.name);
    } else {
        assert_eq!(&data_type, &expected.data_type, "{}", expected.name);
    }
    let metadata = field.metadata();
    if let Some(source) = expected.source {
        assert_eq!(
            metadata.get(SOURCE_TYPE_KEY).map(String::as_str),
            Some(source),
            "{}",
            expected.name
        );
    }
    assert_eq!(
        metadata.get(AS_TEXT_KEY).map(String::as_str),
        expected.as_text.then_some("true"),
        "{}",
        expected.name
    );
    if let Some(extension) = expected.extension {
        assert_eq!(
            metadata.get(EXTENSION_NAME_KEY).map(String::as_str),
            Some(extension),
            "{}",
            expected.name
        );
    }
}

fn one_batch(batches: Vec<RecordBatch>) -> RecordBatch {
    arrow_select::concat::concat_batches(&batches[0].schema(), &batches).expect("concat")
}

async fn types_round_trip(warehouse: &Warehouse) {
    let (schema, batches) = run(warehouse, "SELECT * FROM shop.kinds", &[], QueryOptions::default())
        .await
        .expect("query");
    let expected = expected_kinds(warehouse.kind);
    assert_eq!(schema.fields().len(), expected.len());
    for (field, expected) in schema.fields().iter().zip(&expected) {
        check_field(field, expected);
    }
    let batch = one_batch(batches);
    assert_eq!(batch.num_rows(), 2);
    for (index, column) in batch.columns().iter().enumerate() {
        assert!(column.is_valid(0), "{} is null in the first row", schema.field(index).name());
        assert!(column.is_null(1), "{} is not null in the second row", schema.field(index).name());
    }
    let value = |name: &str| {
        let shown = rows(&[batch.project(&[schema.index_of(name).expect(name)]).expect(name)]);
        shown[0][0].clone()
    };
    assert_eq!(value("d"), "2026-03-04");
    assert_eq!(value("t"), "12:34:56.789");
    assert_eq!(value("ts"), "2026-03-04T05:06:07.123456");
    let tz = batch
        .column(schema.index_of("tz").expect("tz"))
        .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
        .value(0);
    assert_eq!(tz, 1_772_593_567_000_000, "the instant 2026-03-04 03:06:07 UTC");
    assert_eq!(value("n18"), "12345.67");
    assert_eq!(value("n38"), "1234567890123456789012345678.0123456789");
    let interval = batch
        .column(schema.index_of("iv").expect("iv"))
        .as_primitive::<IntervalMonthDayNanoType>()
        .value(0);
    assert_eq!(interval, IntervalMonthDayNano::new(14, 3, 14_706_789_000_000));
    let list = batch.column(schema.index_of("arr").expect("arr")).as_list::<i32>().value(0);
    let items: Vec<Option<i32>> = list.as_primitive::<Int32Type>().iter().collect();
    assert_eq!(items, vec![Some(1), None, Some(3)]);
    let pair = batch.column(schema.index_of("pair").expect("pair")).as_struct();
    assert_eq!(pair.column(0).as_primitive::<Int32Type>().value(0), 7);
    assert_eq!(pair.column(1).as_string::<i32>().value(0), "seven");
    assert_eq!(value("js"), r#"{"a": 1}"#);
    assert_eq!(value("b"), "true");
    assert_eq!(
        batch.column(schema.index_of("by").expect("by")).as_binary::<i32>().value(0),
        [1u8, 2]
    );
    let uuid = batch
        .column(schema.index_of("u").expect("u"))
        .as_fixed_size_binary()
        .value(0)
        .to_vec();
    assert_eq!(
        uuid,
        uuid::Uuid::parse_str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
            .expect("uuid")
            .as_bytes()
            .to_vec()
    );
    match warehouse.kind {
        Kind::Postgres => {
            assert_eq!(
                value("n60"),
                "1234567890123456789012345678901234567890123456789012345.12345"
            );
            assert_eq!(value("nfree"), "3.14159265358979323846264338327950288419716939937510");
            assert_eq!(value("i8"), "9223372036854775807");
            assert_eq!(value("ip"), "10.0.0.1");
        }
        Kind::DuckDb => {
            assert_eq!(value("h"), "170141183460469231731687303715884105727");
            assert_eq!(value("uh"), "340282366920938463463374607431768211455");
            assert_eq!(value("ub"), "18446744073709551615");
            assert_eq!(value("ttz"), "12:34:56+02");
            assert_eq!(value("bits"), "0101");
        }
    }
}

async fn everyday_queries(warehouse: &Warehouse) {
    let shown = |sql: &'static str| async move {
        let (_, batches) = run(warehouse, sql, &[], QueryOptions::default())
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        rows(&batches)
    };
    let totals = shown("SELECT sum(amount) AS s, avg(amount) AS a, count(*) AS n FROM shop.orders").await;
    assert_eq!(totals[0][0], "119.85");
    assert_eq!(totals[0][1].parse::<f64>().expect("avg"), 29.9625);
    assert_eq!(totals[0][2], "4");
    let integers = shown("SELECT sum(order_id) AS s, avg(order_id) AS a FROM shop.orders").await;
    assert_eq!(integers[0][0], "46");
    assert_eq!(integers[0][1].parse::<f64>().expect("avg"), 11.5);
    let months = shown(
        "SELECT date_trunc('month', placed_at) AS month, count(*) AS n FROM shop.orders GROUP BY 1 ORDER BY 1",
    )
    .await;
    assert_eq!(
        months,
        vec![
            vec!["2026-01-01T00:00:00".to_owned(), "1".to_owned()],
            vec!["2026-02-01T00:00:00".to_owned(), "2".to_owned()],
            vec!["2026-03-01T00:00:00".to_owned(), "1".to_owned()],
        ]
    );
    let years = shown("SELECT extract(year FROM placed_at) AS y FROM shop.orders ORDER BY order_id LIMIT 1").await;
    assert_eq!(years[0][0], "2026");
    let regions = shown(
        "SELECT c.region, count(*) AS n, sum(o.amount) AS total FROM shop.orders o \
         JOIN shop.customers c ON c.customer_id = o.customer_id GROUP BY c.region ORDER BY c.region",
    )
    .await;
    assert_eq!(
        regions,
        vec![
            vec!["north".to_owned(), "3".to_owned(), "19.85".to_owned()],
            vec!["south".to_owned(), "1".to_owned(), "100.00".to_owned()],
        ]
    );
}

async fn parameters(warehouse: &Warehouse) {
    let date = chrono::NaiveDate::from_ymd_opt(2026, 3, 4).expect("date");
    let time = chrono::NaiveTime::from_hms_milli_opt(12, 34, 56, 789).expect("time");
    let cases: Vec<(Param, Option<&str>)> = vec![
        (Param::Bool(true), Some("true")),
        (Param::Int64(-42), Some("-42")),
        (Param::UInt64(u64::MAX), Some("18446744073709551615")),
        (Param::Float64(1.5), Some("1.5")),
        (Param::Decimal("12.50".to_owned()), Some("12.50")),
        (Param::Text("héllo $1".to_owned()), Some("héllo $1")),
        (Param::Bytes(vec![1, 2]), Some("0102")),
        (Param::Date(date), Some("2026-03-04")),
        (Param::Time(time), Some("12:34:56.789")),
        (Param::Timestamp(date.and_time(time)), Some("2026-03-04T12:34:56.789")),
        (Param::TimestampTz(date.and_time(time).and_utc()), None),
        (Param::Interval { months: 1, days: 2, microseconds: 3 }, None),
        (Param::Null, Some("NULL")),
    ];
    for (param, shown) in cases {
        let (_, batches) = run(warehouse, "SELECT $1 AS v", std::slice::from_ref(&param), QueryOptions::default())
            .await
            .unwrap_or_else(|error| panic!("{param:?}: {error}"));
        if let Some(shown) = shown {
            assert_eq!(rows(&batches)[0][0], shown, "{param:?}");
        }
    }
    let (_, batches) = run(
        warehouse,
        "SELECT count(*) AS n FROM shop.orders WHERE customer_id = $1 AND amount > $2",
        &[Param::Int64(1), Param::Decimal("5".to_owned())],
        QueryOptions::default(),
    )
    .await
    .expect("filtered");
    assert_eq!(rows(&batches)[0][0], "2");
    let (_, batches) = run(warehouse, "SELECT '$1' AS v -- $2\n", &[], QueryOptions::default())
        .await
        .expect("a placeholder in a string or comment");
    assert_eq!(rows(&batches)[0][0], "$1");
    let wrong = run(warehouse, "SELECT $1 AS a, $2 AS b", &[Param::Int64(1)], QueryOptions::default()).await;
    assert_eq!(wrong.err(), Some(QueryError::ParamCount { expected: 2, given: 1 }));
}

fn long_query(kind: Kind) -> &'static str {
    match kind {
        Kind::Postgres => "SELECT pg_sleep(60)",
        Kind::DuckDb => "SELECT sum(a.range * b.range) AS s FROM range(1000000000) a, range(1000) b",
    }
}

fn many_rows(kind: Kind) -> &'static str {
    match kind {
        Kind::Postgres => "SELECT g FROM generate_series(1, 100000000) g",
        Kind::DuckDb => "SELECT range AS g FROM range(10000000000)",
    }
}

/// Whether the server still runs a statement starting with `sql`; DuckDB runs in this process, so a stopped stream is the evidence there.
async fn still_running(warehouse: &Warehouse, sql: &str) -> bool {
    let Some(observer) = &warehouse.observer else {
        return false;
    };
    for _ in 0..50 {
        let running: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query = $1",
                &[&sql],
            )
            .await
            .expect("activity")
            .get(0);
        if running == 0 {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    true
}

async fn deadline_stops_the_query(warehouse: &Warehouse) {
    let sql = long_query(warehouse.kind);
    let started = Instant::now();
    let options = QueryOptions {
        deadline: Some(Instant::now() + Duration::from_secs(1)),
        cancel: None,
    };
    let outcome = run(warehouse, sql, &[], options).await;
    assert_eq!(outcome.err(), Some(QueryError::DeadlineExceeded));
    assert!(started.elapsed() < Duration::from_secs(20), "took {:?}", started.elapsed());
    assert!(!still_running(warehouse, sql).await, "the server still runs the statement");
}

async fn cancel_stops_the_stream(warehouse: &Warehouse) {
    let sql = many_rows(warehouse.kind);
    let handle = CancelHandle::new();
    let options = QueryOptions {
        deadline: None,
        cancel: Some(handle.clone()),
    };
    let mut stream = query(&warehouse.connection, sql, &[], options).await.expect("query");
    let first = stream.next().await.expect("a first batch").expect("batch");
    assert!(first.num_rows() > 0);
    handle.cancel();
    let mut ended = None;
    while let Some(item) = stream.next().await {
        if let Err(error) = item {
            ended = Some(error);
            break;
        }
    }
    assert_eq!(ended, Some(QueryError::Cancelled));
    assert!(!still_running(warehouse, sql).await, "the server still runs the statement");
    let (_, batches) = run(warehouse, "SELECT 1 AS one", &[], QueryOptions::default())
        .await
        .expect("the connection runs the next query");
    assert_eq!(rows(&batches)[0][0], "1");
}

async fn catalog_matches_query(warehouse: &Warehouse) {
    let schemas = list_schemas(&warehouse.connection).await.expect("schemas");
    assert!(schemas.iter().any(|schema| schema.name == "shop"), "{schemas:?}");
    let tables = list_tables(&warehouse.connection, "shop").await.expect("tables");
    let names: Vec<(&str, TableKind)> = tables.iter().map(|table| (table.name.as_str(), table.kind)).collect();
    assert_eq!(
        names,
        vec![
            ("customers", TableKind::Table),
            ("kinds", TableKind::Table),
            ("orders", TableKind::Table)
        ]
    );
    let described = describe_table(&warehouse.connection, "shop", "kinds").await.expect("describe");
    let (schema, _) = run(warehouse, "SELECT * FROM shop.kinds", &[], QueryOptions::default())
        .await
        .expect("query");
    let queried: Vec<Field> = schema.fields().iter().map(|field| field.as_ref().clone()).collect();
    assert_eq!(described.columns, queried);
}

async fn writes_are_refused(warehouse: &Warehouse) {
    for sql in [
        "CREATE TABLE shop.written (i INTEGER)",
        "INSERT INTO shop.customers VALUES (9, 'west')",
    ] {
        let outcome = run(warehouse, sql, &[], QueryOptions::default()).await;
        assert!(matches!(outcome, Err(QueryError::ReadOnly(_))), "{sql}: {outcome:?}");
    }
    let (_, batches) = run(warehouse, "SELECT count(*) AS n FROM shop.customers", &[], QueryOptions::default())
        .await
        .expect("count");
    assert_eq!(rows(&batches)[0][0], "3");
}

macro_rules! contract {
    ($warehouse:ident, $kind:expr) => {
        mod $warehouse {
            use super::*;

            #[tokio::test(flavor = "multi_thread")]
            async fn given_each_type_when_queried_then_it_keeps_its_exact_arrow_type() {
                types_round_trip(&warehouse($kind).await).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn given_everyday_queries_when_run_then_they_answer() {
                everyday_queries(&warehouse($kind).await).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn given_parameters_of_each_type_when_bound_then_they_read_back() {
                parameters(&warehouse($kind).await).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn given_a_deadline_when_a_query_runs_past_it_then_the_server_cancels_it() {
                deadline_stops_the_query(&warehouse($kind).await).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn given_a_cancel_mid_stream_when_cancelled_then_the_stream_and_statement_stop() {
                cancel_stops_the_stream(&warehouse($kind).await).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn given_the_catalog_when_described_then_it_matches_the_query_types() {
                catalog_matches_query(&warehouse($kind).await).await;
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn given_a_statement_that_writes_when_run_then_it_is_refused() {
                writes_are_refused(&warehouse($kind).await).await;
            }
        }
    };
}

contract!(postgres, Kind::Postgres);
contract!(duckdb, Kind::DuckDb);
