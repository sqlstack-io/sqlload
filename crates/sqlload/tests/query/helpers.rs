//! The warehouses the query contract runs on, each set up with the same tables.

use std::future::ready;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, new_empty_array};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use futures_util::future::LocalBoxFuture;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use sqlload::project::models::ConnectionConfig;
use sqlload::query::constants::{AS_TEXT_KEY, EXTENSION_NAME_KEY, SOURCE_TYPE_KEY};
use sqlload::query::errors::QueryError;
use sqlload::query::main::open_connection::open_connection;
use sqlload::query::main::query::query;
use sqlload::query::models::{Param, QueryOptions, QueryStream};
use sqlload_testkit::postgres::constants::{DATABASE, PASSWORD, USER};
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;

use crate::test_types::{Expected, Held, Warehouse};

/// Tables every warehouse has: `shop.orders` and `shop.customers`, joined and grouped by the everyday queries.
const SHOP: &str = "
CREATE SCHEMA shop;
CREATE TABLE shop.customers (customer_id BIGINT, region VARCHAR);
INSERT INTO shop.customers VALUES (1, 'north'), (2, 'south'), (3, 'north');
CREATE TABLE shop.orders (order_id BIGINT, customer_id BIGINT, amount DECIMAL(18, 2), placed_at TIMESTAMP);
INSERT INTO shop.orders VALUES
  (10, 1, 12.50, TIMESTAMP '2026-01-15 10:00:00'),
  (11, 1, 7.25, TIMESTAMP '2026-02-03 11:30:00'),
  (12, 2, 100.00, TIMESTAMP '2026-02-20 09:15:00'),
  (13, 3, 0.10, TIMESTAMP '2026-03-01 00:00:00');
";

const POSTGRES_TYPES: &str = "
ALTER DATABASE app SET TimeZone = 'Europe/Paris';
CREATE TYPE shop.pair AS (a integer, b text);
CREATE TABLE shop.kinds (
  d date, t time, ts timestamp, tz timestamptz,
  n18 numeric(18, 2), n38 numeric(38, 10), n60 numeric(60, 5), nfree numeric,
  i8 bigint, iv interval, arr integer[], pair shop.pair, js jsonb, b boolean, bin bytea, u uuid,
  m money, ip inet
);
INSERT INTO shop.kinds VALUES (
  DATE '2026-03-04', TIME '12:34:56.789', TIMESTAMP '2026-03-04 05:06:07.123456', TIMESTAMPTZ '2026-03-04 05:06:07+02',
  12345.67, 1234567890123456789012345678.0123456789, 1234567890123456789012345678901234567890123456789012345.12345,
  3.14159265358979323846264338327950288419716939937510,
  9223372036854775807, INTERVAL '1 year 2 months 3 days 04:05:06.789', '{1,NULL,3}', ROW(7, 'seven'),
  '{\"a\": 1}', true, '\\x0102', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 12.34, '10.0.0.1'
), (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
";

const DUCKDB_TYPES: &str = "
SET TimeZone = 'Europe/Paris';
CREATE TYPE shop.mood AS ENUM ('happy', 'sad');
CREATE TABLE shop.kinds (
  d DATE, t TIME, ts TIMESTAMP, tz TIMESTAMPTZ,
  n18 DECIMAL(18, 2), n38 DECIMAL(38, 10), h HUGEINT, uh UHUGEINT, ub UBIGINT,
  iv INTERVAL, arr INTEGER[], pair STRUCT(a INTEGER, b VARCHAR), m MAP(VARCHAR, INTEGER), js JSON,
  b BOOLEAN, bin BLOB, u UUID, ttz TIMETZ, bits BIT
);
INSERT INTO shop.kinds VALUES (
  DATE '2026-03-04', TIME '12:34:56.789', TIMESTAMP '2026-03-04 05:06:07.123456', TIMESTAMPTZ '2026-03-04 05:06:07+02',
  12345.67, 1234567890123456789012345678.0123456789,
  170141183460469231731687303715884105727, 340282366920938463463374607431768211455, 18446744073709551615,
  INTERVAL '1 year 2 months 3 days 04:05:06.789', [1, NULL, 3], {'a': 7, 'b': 'seven'}, MAP {'k': 1}, '{\"a\": 1}',
  true, '\\x01\\x02'::BLOB, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '12:34:56+02'::TIMETZ, '0101'::BIT
), (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
";

/// A Postgres 17 container with the contract's tables, its session zone set to Paris.
pub(crate) fn postgres() -> LocalBoxFuture<'static, Result<Warehouse, String>> {
    async {
        let postgres = start_postgres().await?;
        let client = connect(&postgres).await?;
        client
            .batch_execute(SHOP)
            .await
            .map_err(|error| format!("shop tables: {error}"))?;
        client
            .batch_execute(POSTGRES_TYPES)
            .await
            .map_err(|error| format!("type table: {error}"))?;
        let config: ConnectionConfig = toml::from_str(&format!(
            "kind = 'postgres'\nhost = '{}'\nport = {}\nuser = '{USER}'\npassword = '{PASSWORD}'\ndbname = '{DATABASE}'\nsslmode = 'disable'\n",
            postgres.host, postgres.port
        ))
        .map_err(|error| format!("connection: {error}"))?;
        let connection = open_connection(&config)
            .await
            .map_err(|error| format!("open: {error}"))?;
        Ok(Warehouse {
            connection,
            observer: Some(client),
            _held: Held::Postgres(Box::new(postgres)),
        })
    }
    .boxed_local()
}

/// A DuckDB file with the contract's tables.
pub(crate) fn duckdb() -> LocalBoxFuture<'static, Result<Warehouse, String>> {
    async {
        let folder = tempfile::tempdir().map_err(|error| format!("folder: {error}"))?;
        let path = folder.path().join("store.duckdb");
        let writer =
            duckdb::Connection::open(&path).map_err(|error| format!("create file: {error}"))?;
        writer
            .execute_batch(SHOP)
            .map_err(|error| format!("shop tables: {error}"))?;
        writer
            .execute_batch(DUCKDB_TYPES)
            .map_err(|error| format!("type table: {error}"))?;
        drop(writer);
        let config: ConnectionConfig = toml::from_str(&format!(
            "kind = 'duckdb'\ndatabase = '{}'\n",
            path.display()
        ))
        .map_err(|error| format!("connection: {error}"))?;
        let connection = open_connection(&config)
            .await
            .map_err(|error| format!("open: {error}"))?;
        Ok(Warehouse {
            connection,
            observer: None,
            _held: Held::DuckDb(folder),
        })
    }
    .boxed_local()
}

/// Every batch of `sql` run with `params`, or the error it ended with.
pub(crate) async fn run(
    warehouse: &Warehouse,
    sql: &str,
    params: &[Param],
    options: QueryOptions,
) -> Result<(arrow_schema::SchemaRef, Vec<RecordBatch>), QueryError> {
    let stream = query(&warehouse.connection, sql, params, options).await?;
    let schema = stream.schema();
    let batches = stream.try_collect().await?;
    Ok((schema, batches))
}

/// The error `stream` ends with, skipping the batches before it; `None` if it ends without one.
pub(crate) async fn first_error(stream: QueryStream) -> Option<QueryError> {
    stream
        .filter_map(|item| ready(item.err()))
        .boxed()
        .next()
        .await
}

/// Each row of `batches`, every value as Arrow displays it (`NULL` for null).
pub(crate) fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let options = arrow_cast::display::FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for batch in batches {
        let formatters: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| {
                arrow_cast::display::ArrayFormatter::try_new(column.as_ref(), &options)
                    .expect("formatter")
            })
            .collect();
        for row in 0..batch.num_rows() {
            rows.push(
                formatters
                    .iter()
                    .map(|formatter| formatter.value(row).to_string())
                    .collect(),
            );
        }
    }
    rows
}

/// The first-row value of column `name` in `batch`, as Arrow displays it.
pub(crate) fn first_value(batch: &RecordBatch, name: &str) -> Result<String, String> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|error| error.to_string())?;
    let column = batch.project(&[index]).map_err(|error| error.to_string())?;
    Ok(rows(&[column])[0][0].clone())
}

/// All of `batches` as one batch.
pub(crate) fn one_batch(batches: Vec<RecordBatch>) -> RecordBatch {
    arrow_select::concat::concat_batches(&batches[0].schema(), &batches).expect("concat")
}

/// Whether the server still runs the statement `sql`; DuckDB runs in this process, so a stopped stream is the evidence there.
pub(crate) async fn still_running(warehouse: &Warehouse, sql: &str) -> Result<bool, String> {
    let polls = warehouse
        .observer
        .iter()
        .flat_map(|observer| std::iter::repeat_n(observer, 50));
    let stopped = futures_util::stream::iter(polls)
        .then(|observer| async move {
            let running: i64 = observer
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query = $1",
                    &[&sql],
                )
                .await
                .map_err(|error| format!("activity: {error}"))?
                .get(0);
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok::<_, String>(running)
        })
        .try_skip_while(|running| ready(Ok(*running != 0)))
        .boxed_local()
        .try_next()
        .await?;
    Ok(warehouse.observer.is_some() && stopped.is_none())
}

/// Checks `field` has the name, type and metadata `expected` gives.
pub(crate) fn check_field(field: &Field, expected: &Expected) {
    assert_eq!(field.name(), expected.name);
    assert!(
        (expected.same)(field.data_type(), &expected.data_type),
        "{}: {:?} is not {:?}",
        expected.name,
        field.data_type(),
        expected.data_type
    );
    let metadata = field.metadata();
    assert_eq!(
        expected
            .source
            .and(metadata.get(SOURCE_TYPE_KEY).map(String::as_str)),
        expected.source,
        "{}",
        expected.name
    );
    assert_eq!(
        metadata.get(AS_TEXT_KEY).map(String::as_str),
        expected.as_text.then_some("true"),
        "{}",
        expected.name
    );
    assert_eq!(
        expected
            .extension
            .and(metadata.get(EXTENSION_NAME_KEY).map(String::as_str)),
        expected.extension,
        "{}",
        expected.name
    );
}

/// The same type, exactly.
fn same_type(actual: &DataType, wanted: &DataType) -> bool {
    actual == wanted
}

/// Lists of the same item type, whatever the item field's name and nullability.
fn same_items(actual: &DataType, wanted: &DataType) -> bool {
    let items = |data_type: &DataType| {
        new_empty_array(data_type)
            .as_list_opt::<i32>()
            .map(|list| list.value_type())
    };
    items(actual) == items(wanted)
}

/// Structs with the same field names and types, whatever their nullability.
fn same_children(actual: &DataType, wanted: &DataType) -> bool {
    let children = |data_type: &DataType| {
        new_empty_array(data_type).as_struct_opt().map(|row| {
            row.fields()
                .iter()
                .map(|field| (field.name().clone(), field.data_type().clone()))
                .collect::<Vec<_>>()
        })
    };
    children(actual) == children(wanted)
}

/// Both maps, whatever their entries.
fn both_maps(actual: &DataType, _wanted: &DataType) -> bool {
    new_empty_array(actual).as_map_opt().is_some()
}

/// A column of exactly `data_type`, with no source type, extension or text marker.
pub(crate) fn column(name: &'static str, data_type: DataType) -> Expected {
    Expected {
        name,
        data_type,
        same: same_type,
        source: None,
        as_text: false,
        extension: None,
    }
}

/// A column read as text, its metadata naming the `source` type.
pub(crate) fn text(name: &'static str, source: &'static str) -> Expected {
    Expected {
        source: Some(source),
        as_text: true,
        ..column(name, DataType::Utf8)
    }
}

/// A column of `data_type`, its metadata naming the `source` type.
pub(crate) fn sourced(name: &'static str, data_type: DataType, source: &'static str) -> Expected {
    Expected {
        source: Some(source),
        ..column(name, data_type)
    }
}

/// A column of `data_type` with the Arrow `extension` type.
pub(crate) fn extended(
    name: &'static str,
    data_type: DataType,
    extension: &'static str,
) -> Expected {
    Expected {
        extension: Some(extension),
        ..column(name, data_type)
    }
}

/// A list column of `item` values.
pub(crate) fn list_of(name: &'static str, item: DataType) -> Expected {
    Expected {
        same: same_items,
        ..column(name, DataType::List(Field::new("item", item, true).into()))
    }
}

/// The composite `(a integer, b text)`.
pub(crate) fn pair(name: &'static str) -> Expected {
    let fields: Fields = vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]
    .into();
    Expected {
        same: same_children,
        ..column(name, DataType::Struct(fields))
    }
}

/// A map of text keys to integers.
pub(crate) fn map_of_text_to_int(name: &'static str) -> Expected {
    let entries = DataType::Struct(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int32, true),
        ]
        .into(),
    );
    Expected {
        same: both_maps,
        ..column(
            name,
            DataType::Map(Field::new("entries", entries, false).into(), false),
        )
    }
}

/// The four date and time columns every warehouse has, the zoned one in `zone`, the session's.
pub(crate) fn dates_and_times(zone: &'static str) -> Vec<Expected> {
    let micros = TimeUnit::Microsecond;
    vec![
        column("d", DataType::Date32),
        column("t", DataType::Time64(micros)),
        column("ts", DataType::Timestamp(micros, None)),
        column("tz", DataType::Timestamp(micros, Some(zone.into()))),
    ]
}

/// Runs `body` to completion on a multi-threaded runtime.
pub(crate) fn run_async(
    body: impl std::future::Future<Output = Result<(), String>>,
) -> Result<(), String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?
        .block_on(body)
}

/// `rows` without the cells `numbers` names by row and column.
pub(crate) fn without_numbers(
    rows: &[Vec<String>],
    numbers: &[(usize, usize, f64)],
) -> Vec<Vec<String>> {
    rows.iter()
        .enumerate()
        .map(|(row, cells)| {
            cells
                .iter()
                .enumerate()
                .filter(|(column, _)| {
                    !numbers.iter().any(|(number_row, number_column, _)| {
                        (*number_row, *number_column) == (row, *column)
                    })
                })
                .map(|(_, cell)| cell.clone())
                .collect()
        })
        .collect()
}

/// The SQL a query on the fake BigQuery asks for, and the SQL the fake sees once `$1` is `@p1`.
pub(crate) const ORDERS_ASKED: &str = "SELECT order_id FROM shop.orders WHERE customer_id = $1";
pub(crate) const ORDERS_SENT: &str = "SELECT order_id FROM shop.orders WHERE customer_id = @p1";

/// A fake BigQuery project answering [`ORDERS_SENT`] with orders 10 and 11 and an `INSERT` as a statement that writes, the statements in `held` never finishing; and a query connection to it.
pub(crate) async fn bigquery_orders(
    held: &[&str],
) -> Result<
    (
        sqlload_testkit::fake_bigquery::models::FakeBigQuery,
        Warehouse,
    ),
    String,
> {
    use sqlload_testkit::fake_bigquery::models::FakeAnswer;
    use std::sync::Arc;
    let fake =
        sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery().await?;
    let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "order_id",
        DataType::Int64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(arrow_array::Int64Array::from(vec![10, 11]))],
    )
    .map_err(|error| error.to_string())?;
    fake.place_answer(
        ORDERS_SENT,
        FakeAnswer {
            statement_type: "SELECT".to_owned(),
            fields: serde_json::json!([{ "name": "order_id", "type": "INTEGER", "mode": "NULLABLE" }]),
            batches: vec![batch],
        },
    );
    fake.place_answer(
        "INSERT INTO shop.orders VALUES (1)",
        FakeAnswer {
            statement_type: "INSERT".to_owned(),
            ..FakeAnswer::default()
        },
    );
    fake.state
        .lock()
        .held_jobs
        .extend(held.iter().map(|statement| (*statement).to_owned()));
    let warehouse = bigquery_warehouse(&fake).await?;
    Ok((fake, warehouse))
}

/// A fake BigQuery project answering `statement` as a SELECT of `fields` (its dry-run schema) with `batch`, as the Storage Read API would send it; and a query connection to it.
pub(crate) async fn bigquery_answering(
    statement: &str,
    (fields, batch): (serde_json::Value, RecordBatch),
) -> Result<Warehouse, String> {
    let fake =
        sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery().await?;
    fake.place_answer(
        statement,
        sqlload_testkit::fake_bigquery::models::FakeAnswer {
            statement_type: "SELECT".to_owned(),
            fields,
            batches: vec![batch],
        },
    );
    bigquery_warehouse(&fake).await
}

/// A fake BigQuery project with the contract's `shop` tables, `kinds` holding [`storage_read_kinds`]' columns, and both `SELECT * FROM shop.kinds` and the `SELECT *` a describe dry-runs answered with them; and a query connection to it.
pub(crate) fn bigquery_shop() -> LocalBoxFuture<'static, Result<Warehouse, String>> {
    async {
        use sqlload_testkit::fake_bigquery::models::{FakeAnswer, FakeTable};
        let fake = sqlload_testkit::fake_bigquery::main::start_fake_bigquery::start_fake_bigquery()
            .await?;
        let (fields, sent, _) = storage_read_kinds()?;
        let columns: Vec<(String, String)> = fields
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .map(|field| {
                (
                    field["name"].as_str().unwrap_or_default().to_owned(),
                    field["type"].as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        {
            let mut state = fake.state.lock();
            for table in ["customers", "orders"] {
                state
                    .tables
                    .insert(format!("shop.{table}"), FakeTable::default());
            }
            state.tables.insert(
                "shop.kinds".to_owned(),
                FakeTable {
                    columns,
                    ..FakeTable::default()
                },
            );
        }
        for statement in [
            "SELECT * FROM shop.kinds",
            "SELECT * FROM `fake-project`.`shop`.`kinds`",
        ] {
            fake.place_answer(
                statement,
                FakeAnswer {
                    statement_type: "SELECT".to_owned(),
                    fields: fields.clone(),
                    batches: vec![sent.clone()],
                },
            );
        }
        bigquery_warehouse(&fake).await
    }
    .boxed_local()
}

/// A fake Databricks workspace answering each `(statement, columns, batches)` of `answers` (its `DESCRIBE QUERY` columns and its Arrow result), the statements in `held` running until cancelled, its session in `zone`; and a query connection to it.
pub(crate) async fn databricks_answering(
    answers: crate::test_types::DatabricksAnswers,
    held: &[&str],
    zone: &str,
) -> Result<
    (
        sqlload_testkit::fake_databricks::models::FakeDatabricks,
        Warehouse,
    ),
    String,
> {
    let fake =
        sqlload_testkit::fake_databricks::main::start_fake_databricks::start_fake_databricks()
            .await?;
    for (statement, described, batches) in answers {
        fake.place_answer(
            statement,
            sqlload_testkit::fake_databricks::models::FakeAnswer {
                described: described
                    .iter()
                    .map(|(name, type_text)| ((*name).to_owned(), (*type_text).to_owned()))
                    .collect(),
                batches,
            },
        );
    }
    {
        let mut state = fake.state.lock();
        state.current_timezone = Some(zone.to_owned());
        state
            .held_statements
            .extend(held.iter().map(|statement| (*statement).to_owned()));
    }
    let warehouse = databricks_warehouse(&fake).await?;
    Ok((fake, warehouse))
}

/// A fake Databricks workspace with the contract's `shop` tables, `kinds` holding an INT and a TIMESTAMP, both `SELECT * FROM shop.kinds` and the `SELECT *` a describe runs answered; and a query connection to it.
pub(crate) fn databricks_shop() -> LocalBoxFuture<'static, Result<Warehouse, String>> {
    async {
        use std::sync::Arc;
        let described = vec![("i", "INT"), ("ts", "TIMESTAMP")];
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("i", DataType::Int32, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("Etc/UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![Some(1), None])),
                Arc::new(
                    arrow_array::TimestampMicrosecondArray::from(vec![Some(0), None])
                        .with_timezone("Etc/UTC"),
                ),
            ],
        )
        .map_err(|error| error.to_string())?;
        let (fake, warehouse) = databricks_answering(
            vec![
                ("SELECT * FROM shop.kinds", described.clone(), vec![batch]),
                ("SELECT * FROM `main`.`shop`.`kinds`", described, Vec::new()),
            ],
            &[],
            "Europe/Paris",
        )
        .await?;
        for table in ["customers", "kinds", "orders"] {
            fake.place_table(&format!("shop.{table}"), &[], Vec::new());
        }
        Ok(warehouse)
    }
    .boxed_local()
}

/// A query connection to the fake Databricks workspace `fake`, signed in as an OAuth client, on catalog `main`.
async fn databricks_warehouse(
    fake: &sqlload_testkit::fake_databricks::models::FakeDatabricks,
) -> Result<Warehouse, String> {
    let connection = open_connection(&ConnectionConfig::Databricks {
        server_hostname: fake.base_url.clone(),
        client_id: Some("id".to_owned()),
        client_secret: Some(sqlload_auth::auth::models::Secret("secret".to_owned())),
        token: None,
        http_path: "/sql/1.0/warehouses/fake".to_owned(),
        catalog: "main".to_owned(),
        volume: None,
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(Warehouse {
        connection,
        _held: Held::Databricks(Box::new(fake.clone())),
        observer: None,
    })
}

/// A query connection to `fake`.
async fn bigquery_warehouse(
    fake: &sqlload_testkit::fake_bigquery::models::FakeBigQuery,
) -> Result<Warehouse, String> {
    let connection = open_connection(&ConnectionConfig::BigQuery {
        project: Some("fake-project".to_owned()),
        location: Some("EU".to_owned()),
        service_account_key: Some(sqlload_auth::auth::models::Secret(fake.key_json.clone())),
        credentials_path: None,
        impersonate_service_account: None,
        base_url: Some(fake.base_url.clone()),
        storage_url: Some(fake.storage_url.clone()),
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(Warehouse {
        connection,
        _held: Held::BigQuery(Box::new(fake.clone())),
        observer: None,
    })
}

/// The dry-run fields of a result of NUMERIC, GEOGRAPHY, INTERVAL, RANGE<DATE> and a repeated INTERVAL; the batch the Storage Read API sends for its two rows (text for the geography and the intervals, with Google's own metadata on the geography); and the batch the query streams from it.
pub(crate) fn storage_read_kinds() -> Result<(serde_json::Value, RecordBatch, RecordBatch), String>
{
    use arrow_array::types::IntervalMonthDayNano;
    use arrow_array::{
        ArrayRef, Date32Array, Decimal128Array, IntervalMonthDayNanoArray, ListArray, StringArray,
        StructArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{IntervalUnit, Schema};
    use std::collections::HashMap;
    use std::sync::Arc;
    let failed = |error: arrow_schema::ArrowError| error.to_string();
    let fields = serde_json::json!([
        { "name": "n", "type": "NUMERIC", "mode": "NULLABLE" },
        { "name": "g", "type": "GEOGRAPHY", "mode": "NULLABLE" },
        { "name": "i", "type": "INTERVAL", "mode": "NULLABLE" },
        { "name": "r", "type": "RANGE", "mode": "NULLABLE", "rangeElementType": { "type": "DATE" } },
        { "name": "waits", "type": "INTERVAL", "mode": "REPEATED" },
    ]);
    let numbers: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(12_345_670_000_000), None])
            .with_precision_and_scale(38, 9)
            .map_err(failed)?,
    );
    let places: ArrayRef = Arc::new(StringArray::from(vec![Some("POINT(1 2)"), None]));
    let bounds = Fields::from(vec![
        Field::new("start", DataType::Date32, true),
        Field::new("end", DataType::Date32, true),
    ]);
    let ranges: ArrayRef = Arc::new(
        StructArray::try_new(
            bounds.clone(),
            vec![
                Arc::new(Date32Array::from(vec![Some(20_000), Some(1)])),
                Arc::new(Date32Array::from(vec![None, Some(2)])),
            ],
            Some(NullBuffer::from(vec![true, false])),
        )
        .map_err(failed)?,
    );
    let offsets = OffsetBuffer::new(vec![0, 1, 1].into());
    let sent_item = Arc::new(Field::new("item", DataType::Utf8, true));
    let sent_waits: ArrayRef = Arc::new(
        ListArray::try_new(
            sent_item.clone(),
            offsets.clone(),
            Arc::new(StringArray::from(vec!["0-0 1 0:0:0"])),
            None,
        )
        .map_err(failed)?,
    );
    let google = HashMap::from([(
        "ARROW:extension:name".to_owned(),
        "google:sqlType:geography".to_owned(),
    )]);
    let sent_schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Decimal128(38, 9), true),
        Field::new("g", DataType::Utf8, true).with_metadata(google),
        Field::new("i", DataType::Utf8, true),
        Field::new("r", DataType::Struct(bounds.clone()), true),
        Field::new("waits", DataType::List(sent_item), false),
    ]));
    let sent = RecordBatch::try_new(
        sent_schema,
        vec![
            numbers.clone(),
            places.clone(),
            Arc::new(StringArray::from(vec![Some("1-2 3 4:05:06.789"), None])),
            ranges.clone(),
            sent_waits,
        ],
    )
    .map_err(failed)?;
    let source = |name: &str| HashMap::from([(SOURCE_TYPE_KEY.to_owned(), name.to_owned())]);
    let interval = DataType::Interval(IntervalUnit::MonthDayNano);
    let item =
        Arc::new(Field::new("item", interval.clone(), true).with_metadata(source("INTERVAL")));
    let streamed_schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Decimal128(38, 9), true),
        Field::new("g", DataType::Utf8, true).with_metadata(HashMap::from([
            (SOURCE_TYPE_KEY.to_owned(), "GEOGRAPHY".to_owned()),
            (AS_TEXT_KEY.to_owned(), "true".to_owned()),
        ])),
        Field::new("i", interval, true).with_metadata(source("INTERVAL")),
        Field::new("r", DataType::Struct(bounds), true).with_metadata(source("RANGE<DATE>")),
        Field::new("waits", DataType::List(item.clone()), true),
    ]));
    let streamed = RecordBatch::try_new(
        streamed_schema,
        vec![
            numbers,
            places,
            Arc::new(IntervalMonthDayNanoArray::from(vec![
                Some(IntervalMonthDayNano::new(14, 3, 14_706_789_000_000)),
                None,
            ])),
            ranges,
            Arc::new(
                ListArray::try_new(
                    item,
                    offsets,
                    Arc::new(IntervalMonthDayNanoArray::from(vec![
                        IntervalMonthDayNano::new(0, 1, 0),
                    ])),
                    None,
                )
                .map_err(failed)?,
            ),
        ],
    )
    .map_err(failed)?;
    Ok((fields, sent, streamed))
}

/// A column the dry run calls `GRAPH_PATH`, which the Storage Read API sends as an integer (1 and NULL), and the text column the query streams from it.
pub(crate) fn storage_read_unknown() -> Result<(serde_json::Value, RecordBatch, RecordBatch), String>
{
    use std::collections::HashMap;
    use std::sync::Arc;
    let failed = |error: arrow_schema::ArrowError| error.to_string();
    let sent_schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "x",
        DataType::Int64,
        true,
    )]));
    let sent = RecordBatch::try_new(
        sent_schema,
        vec![Arc::new(arrow_array::Int64Array::from(vec![Some(1), None]))],
    )
    .map_err(failed)?;
    let text_schema = Arc::new(arrow_schema::Schema::new(vec![
        Field::new("x", DataType::Utf8, true).with_metadata(HashMap::from([
            (SOURCE_TYPE_KEY.to_owned(), "GRAPH_PATH".to_owned()),
            (AS_TEXT_KEY.to_owned(), "true".to_owned()),
        ])),
    ]));
    let streamed = RecordBatch::try_new(
        text_schema,
        vec![Arc::new(arrow_array::StringArray::from(vec![
            Some("1"),
            None,
        ]))],
    )
    .map_err(failed)?;
    Ok((
        serde_json::json!([{ "name": "x", "type": "GRAPH_PATH" }]),
        sent,
        streamed,
    ))
}

/// A batch of one nullable column `name`.
pub(crate) fn one_column(name: &str, column: arrow_array::ArrayRef) -> Result<RecordBatch, String> {
    use arrow_schema::Schema;
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(vec![Field::new(
        name,
        column.data_type().clone(),
        true,
    )]));
    RecordBatch::try_new(schema, vec![column]).map_err(|error| error.to_string())
}

/// What Databricks sends for an INT, a DECIMAL(18,2), a TIMESTAMP, a day-time INTERVAL, an ARRAY<INT> and a GEOMETRY cast to text, and the batch the query streams from it in a Paris session.
pub(crate) fn databricks_kinds() -> Result<(Vec<RecordBatch>, RecordBatch), String> {
    use arrow_array::{
        ArrayRef, Decimal128Array, DurationMicrosecondArray, Int32Array, ListArray, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::Schema;
    use std::collections::HashMap;
    use std::sync::Arc;
    let failed = |error: arrow_schema::ArrowError| error.to_string();
    let list = |item: &str| -> ArrayRef {
        let values = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        Arc::new(ListArray::new(
            Arc::new(Field::new(item, DataType::Int32, true)),
            arrow_buffer::OffsetBuffer::new(vec![0, 3, 3].into()),
            values,
            Some(arrow_buffer::NullBuffer::from(vec![true, false])),
        ))
    };
    let columns = |zone: &str, item: &str| -> Vec<ArrayRef> {
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(
                Decimal128Array::from(vec![Some(1234), None])
                    .with_precision_and_scale(18, 2)
                    .unwrap_or_else(|_| Decimal128Array::from(Vec::<i128>::new())),
            ),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000), None])
                    .with_timezone(zone),
            ),
            Arc::new(DurationMicrosecondArray::from(vec![Some(90_000_000), None])),
            list(item),
            Arc::new(StringArray::from(vec![Some("POINT (1 2)"), None])),
        ]
    };
    let sent_columns = columns("Etc/UTC", "item");
    let sent_fields: Vec<Field> = ["i", "d", "ts", "dt", "arr", "g"]
        .iter()
        .zip(&sent_columns)
        .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
        .collect();
    let sent =
        RecordBatch::try_new(Arc::new(Schema::new(sent_fields)), sent_columns).map_err(failed)?;
    let source = |name: &str| HashMap::from([(SOURCE_TYPE_KEY.to_owned(), name.to_owned())]);
    let expected_fields = vec![
        Field::new("i", DataType::Int32, true),
        Field::new("d", DataType::Decimal128(18, 2), true),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("Europe/Paris".into())),
            true,
        ),
        Field::new("dt", DataType::Duration(TimeUnit::Microsecond), true)
            .with_metadata(source("INTERVAL DAY TO SECOND")),
        Field::new(
            "arr",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, true))),
            true,
        ),
        Field::new("g", DataType::Utf8, true).with_metadata(HashMap::from([
            (SOURCE_TYPE_KEY.to_owned(), "GEOMETRY(4326)".to_owned()),
            (AS_TEXT_KEY.to_owned(), "true".to_owned()),
        ])),
    ];
    let expected = RecordBatch::try_new(
        Arc::new(Schema::new(expected_fields)),
        columns("Europe/Paris", "element"),
    )
    .map_err(failed)?;
    Ok((vec![sent], expected))
}

/// `Some` when `SQLLOAD_QUERY_LIVE` (comma-separated) names the live warehouse `kind`, which runs its live cases; `None` skips them.
fn live_named(kind: &str) -> Option<()> {
    let named = std::env::var("SQLLOAD_QUERY_LIVE").unwrap_or_default();
    named
        .split(',')
        .find(|name| name.trim() == kind)
        .map(|_| ())
}

/// `name`'s value, or an error naming it.
fn live_setting(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

/// A query connection to `connection` for a live case.
async fn live_connection(connection: &ConnectionConfig) -> Result<Option<Warehouse>, String> {
    let connection = open_connection(connection)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Some(Warehouse {
        connection,
        _held: Held::Live,
        observer: None,
    }))
}

/// A query connection to live BigQuery when `SQLLOAD_QUERY_LIVE` names `bigquery`, signed in with `GCP_BQ_SANDBOX_SA_KEY` in its key's project; the cases read no tables and create nothing.
pub(crate) async fn live_bigquery_warehouse() -> Result<Option<Warehouse>, String> {
    let Some(()) = live_named("bigquery") else {
        return Ok(None);
    };
    live_connection(&ConnectionConfig::BigQuery {
        project: None,
        location: None,
        service_account_key: Some(sqlload_auth::auth::models::Secret(live_setting(
            "GCP_BQ_SANDBOX_SA_KEY",
        )?)),
        credentials_path: None,
        impersonate_service_account: None,
        base_url: None,
        storage_url: None,
    })
    .await
}

/// A query connection to live Databricks when `SQLLOAD_QUERY_LIVE` names `databricks`, signed in with `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`, on the catalog `SQLLOAD_DATABRICKS_CATALOG` (`workspace` when unset). The cases read no tables and create nothing; the warehouse is only sent statements.
pub(crate) async fn live_databricks_warehouse() -> Result<Option<Warehouse>, String> {
    let Some(()) = live_named("databricks") else {
        return Ok(None);
    };
    live_connection(&ConnectionConfig::Databricks {
        server_hostname: live_setting("DATABRICKS_HOST")?,
        client_id: Some(live_setting("DATABRICKS_CLIENT_ID")?),
        client_secret: Some(sqlload_auth::auth::models::Secret(live_setting(
            "DATABRICKS_CLIENT_SECRET",
        )?)),
        token: None,
        http_path: live_setting("DATABRICKS_HTTP_PATH")?,
        catalog: std::env::var("SQLLOAD_DATABRICKS_CATALOG")
            .unwrap_or_else(|_| "workspace".to_owned()),
        volume: None,
    })
    .await
}

/// A live case's column types and rows as Arrow displays them, or its error.
pub(crate) fn live_answer(
    warehouse: &Warehouse,
    test_case: &crate::test_types::LiveTestCase,
) -> impl std::future::Future<Output = Result<(Vec<DataType>, Vec<Vec<String>>), QueryError>> {
    let options = QueryOptions {
        deadline: test_case
            .deadline
            .map(|deadline| std::time::Instant::now() + deadline),
        cancel: None,
    };
    async move {
        let (schema, batches) = run(warehouse, test_case.sql, &test_case.params, options).await?;
        Ok((
            schema
                .fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect(),
            rows(&batches),
        ))
    }
}

/// A live case's expected answer, its rows as owned text.
pub(crate) fn live_expected(
    expected: &Result<(Vec<DataType>, Vec<Vec<&'static str>>), QueryError>,
) -> Result<(Vec<DataType>, Vec<Vec<String>>), QueryError> {
    expected.clone().map(|(types, rows)| {
        (
            types,
            rows.iter()
                .map(|row| row.iter().map(|value| (*value).to_owned()).collect())
                .collect(),
        )
    })
}
