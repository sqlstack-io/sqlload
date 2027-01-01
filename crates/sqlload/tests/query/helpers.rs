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

use crate::test_types::{
    BigQueryJobs, DatabricksHistory, Dropping, Expected, Held, LiveDatabricksSettings, NoRecord,
    Observe, PostgresActivity, Throwaway, Warehouse,
};

/// The schema the cases' SQL names, which each warehouse maps to its own.
pub(crate) const SHOP_NAME: &str = "shop";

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
pub(crate) fn postgres() -> LocalBoxFuture<'static, Result<Option<Warehouse>, String>> {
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
        Ok(Some(Warehouse {
            connection,
            shop: SHOP_NAME.to_owned(),
            observer: Box::new(PostgresActivity(client)),
            _held: Held::Postgres(Box::new(postgres)),
        }))
    }
    .boxed_local()
}

/// A DuckDB file with the contract's tables.
pub(crate) fn duckdb() -> LocalBoxFuture<'static, Result<Option<Warehouse>, String>> {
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
        Ok(Some(Warehouse {
            connection,
            shop: SHOP_NAME.to_owned(),
            observer: Box::new(NoRecord),
            _held: Held::DuckDb(folder),
        }))
    }
    .boxed_local()
}

/// `sql` with the contract's `shop.` tables in the warehouse's own schema.
pub(crate) fn shop_sql(warehouse: &Warehouse, sql: &str) -> String {
    sql.replace(&format!("{SHOP_NAME}."), &format!("{}.", warehouse.shop))
}

/// What `dialects` expects on `warehouse`, or `expected` when its dialect is not among them.
pub(crate) fn on_warehouse<'a, T>(
    warehouse: &str,
    expected: &'a T,
    dialects: &'a [crate::test_types::Dialect<T>],
) -> &'a T {
    dialects
        .iter()
        .find(|dialect| dialect.warehouse == warehouse)
        .map_or(expected, |dialect| &dialect.expected)
}

/// Every batch of `sql` (its `shop.` tables in the warehouse's schema) run with `params`, or the error it ended with.
pub(crate) async fn run(
    warehouse: &Warehouse,
    sql: &str,
    params: &[Param],
    options: QueryOptions,
) -> Result<(arrow_schema::SchemaRef, Vec<RecordBatch>), QueryError> {
    let stream = query(
        &warehouse.connection,
        &shop_sql(warehouse, sql),
        params,
        options,
    )
    .await?;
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

impl Observe for PostgresActivity {
    fn ended<'a>(&'a self, sql: &'a str) -> LocalBoxFuture<'a, Result<Option<String>, String>> {
        async move {
            let polls = std::iter::repeat_n(&self.0, 50);
            let running = futures_util::stream::iter(polls)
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
            running
                .map(|_| None)
                .ok_or_else(|| format!("Postgres still runs {sql:?}"))
        }
        .boxed_local()
    }
}

impl Observe for NoRecord {
    fn ended<'a>(&'a self, _sql: &'a str) -> LocalBoxFuture<'a, Result<Option<String>, String>> {
        ready(Ok(None)).boxed_local()
    }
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
        shop: SHOP_NAME.to_owned(),
        _held: Held::Databricks(Box::new(fake.clone())),
        observer: Box::new(NoRecord),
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
        shop: SHOP_NAME.to_owned(),
        _held: Held::BigQuery(Box::new(fake.clone())),
        observer: Box::new(NoRecord),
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

/// A query connection to `connection` for a live case, holding `held`.
async fn live_connection(
    connection: &ConnectionConfig,
    held: Held,
) -> Result<Option<Warehouse>, String> {
    let connection = open_connection(connection)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Some(Warehouse {
        connection,
        shop: SHOP_NAME.to_owned(),
        _held: held,
        observer: Box::new(NoRecord),
    }))
}

/// A query connection to live BigQuery when `SQLLOAD_QUERY_LIVE` names `bigquery`, signed in with `GCP_BQ_SANDBOX_SA_KEY` in its key's project; the cases read no tables and create nothing.
pub(crate) async fn live_bigquery_warehouse() -> Result<Option<Warehouse>, String> {
    let Some(()) = live_named(BIGQUERY_LIVE) else {
        return Ok(None);
    };
    live_connection(
        &ConnectionConfig::BigQuery {
            project: None,
            location: None,
            service_account_key: Some(sqlload_auth::auth::models::Secret(live_setting(
                "GCP_BQ_SANDBOX_SA_KEY",
            )?)),
            credentials_path: None,
            impersonate_service_account: None,
            base_url: None,
            storage_url: None,
        },
        Held::Live,
    )
    .await
}

/// A query connection to live Databricks when `SQLLOAD_QUERY_LIVE` names `databricks`, signed in with `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`, on the catalog `SQLLOAD_DATABRICKS_CATALOG` (`workspace` when unset). The cases read no tables and create nothing; the warehouse is only sent statements.
pub(crate) async fn live_databricks_warehouse() -> Result<Option<Warehouse>, String> {
    let Some(()) = live_named(DATABRICKS_LIVE) else {
        return Ok(None);
    };
    live_connection(
        &ConnectionConfig::Databricks {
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
        },
        Held::Throwaway(Throwaway {
            schema: String::new(),
            _one_at_a_time: Some(one_databricks_case()),
            dropping: None,
        }),
    )
    .await
}

/// The lock each live Databricks case holds from setup to teardown.
fn one_databricks_case() -> std::sync::MutexGuard<'static, ()> {
    DATABRICKS_ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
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

/// The client application Databricks's query history names for SQLLoad's statements.
const SQLLOAD_CLIENT: &str = "sqlload";

/// Held by each live Databricks case from its setup to its teardown, so the cases run one at a time and each finds its own statement in the query history.
static DATABRICKS_ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The live warehouses' names in the contract's list and in `SQLLOAD_QUERY_LIVE`.
pub(crate) const BIGQUERY_LIVE: &str = "bigquery";
pub(crate) const DATABRICKS_LIVE: &str = "databricks";

/// How many throwaway schemas this run has named, so parallel cases never share one.
static THROWAWAYS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl Drop for Throwaway {
    fn drop(&mut self) {
        let schema = self.schema.clone();
        let dropped = self.dropping.take().map(|dropping| {
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|error| error.to_string())?
                    .block_on(dropping())
            })
            .join()
            .map_err(|_| "the drop panicked".to_owned())
            .and_then(|outcome| outcome)
        });
        dropped
            .iter()
            .for_each(|outcome| eprintln!("throwaway schema {schema}: dropped {outcome:?}"));
    }
}

/// A new throwaway schema name under `variable`'s value, which must start with `sqlload_`, the only schemas the live cases create and drop.
fn throwaway_name(variable: &str) -> Result<String, String> {
    let base = plain(variable, live_setting(variable)?, &['_'])?;
    base.starts_with("sqlload_").then_some(()).ok_or_else(|| {
        format!("{variable} must start with sqlload_, the only schemas the live cases may create and drop, not {base:?}")
    })?;
    Ok(format!(
        "{base}_query_{}_{}",
        std::process::id(),
        THROWAWAYS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ))
}

/// `value`, the setting `variable`, when it holds only ASCII letters, digits and `also`, so it names one schema, catalog or location wherever the SQL quotes it.
fn plain(variable: &str, value: String, also: &[char]) -> Result<String, String> {
    value
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || also.contains(&character))
        .then_some(())
        .ok_or_else(|| {
            format!("{variable} may hold only letters, digits and {also:?}, not {value:?}")
        })?;
    Ok(value)
}

/// How far this machine's clock and Databricks's may differ: the history's window opens this long before the warehouse is handed over, which waits twice this long after its last setup statement.
const CLOCK_MARGIN_MS: i64 = 1000;

/// Milliseconds since the epoch.
fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// `text` as a quoted SQL string literal, in the backslash-escaped form BigQuery and Databricks both read.
fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The first `Some` `poll` gives, polling every three seconds up to forty times, as the services publish their records of a statement some seconds after it ends; `None` when none did.
async fn first_record<'a, F>(poll: impl Fn() -> F) -> Result<Option<String>, String>
where
    F: std::future::Future<Output = Result<Option<String>, String>> + 'a,
{
    futures_util::stream::iter(0..40)
        .then(|_| {
            let polled = poll();
            async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                polled.await
            }
        })
        .try_skip_while(|record| ready(Ok(record.is_none())))
        .boxed_local()
        .try_next()
        .await
        .map(Option::flatten)
}

/// A live BigQuery client signed in with `key`, running its jobs in `location`, and the key's project.
fn live_bigquery_client(
    key: &str,
    location: &str,
) -> Result<(sqlload::bigquery_api::models::BigQueryClient, String), String> {
    let credentials = sqlload_auth::google_identity::main::google_credentials::google_credentials(
        Some(&sqlload_auth::auth::models::Secret(key.to_owned())),
        None,
        &|_| None,
    )?;
    let project = credentials
        .project()
        .ok_or_else(|| "GCP_BQ_SANDBOX_SA_KEY names no project_id".to_owned())?;
    let http = sqlload_auth::http::main::http_client::build_http_client(
        &sqlload_auth::http::models::ConnectionCounter::default(),
    )
    .map_err(|error| error.to_string())?;
    Ok((
        sqlload::bigquery_api::models::BigQueryClient::new(
            http,
            (&project, Some(location)),
            credentials,
            (None, None),
        ),
        project,
    ))
}

/// Live BigQuery with the contract's tables in a throwaway dataset under `SQLLOAD_BIGQUERY_DATASET`, in `SQLLOAD_BIGQUERY_LOCATION` (`europe-west2` when unset), signed in with `GCP_BQ_SANDBOX_SA_KEY`, when `SQLLOAD_QUERY_LIVE` names `bigquery`. Its tables expire in a day should the drop fail; the dataset itself stays until dropped. Nothing is dropped unless this setup created the dataset.
pub(crate) fn bigquery_live() -> LocalBoxFuture<'static, Result<Option<Warehouse>, String>> {
    async {
        let Some(()) = live_named(BIGQUERY_LIVE) else {
            return Ok(None);
        };
        use sqlload::bigquery_api::main::jobs::run_query::run_query;
        let key = live_setting("GCP_BQ_SANDBOX_SA_KEY")?;
        let location = plain(
            "SQLLOAD_BIGQUERY_LOCATION",
            std::env::var("SQLLOAD_BIGQUERY_LOCATION")
                .unwrap_or_else(|_| "europe-west2".to_owned()),
            &['-'],
        )?;
        let dataset = throwaway_name("SQLLOAD_BIGQUERY_DATASET")?;
        let (client, project) = live_bigquery_client(&key, &location)?;
        let path = format!("`{project}`.`{dataset}`");
        let mut armed: Option<Dropping> = Some(Box::new({
                let (key, location, path) = (key.clone(), location.clone(), path.clone());
                move || {
                    async move {
                        let (client, _) = live_bigquery_client(&key, &location)?;
                        run_query(&client, &format!("DROP SCHEMA IF EXISTS {path} CASCADE"))
                            .await
                            .map(|_| ())
                            .map_err(|error| error.to_string())
                    }
                    .boxed()
                }
            }));
        let statements = [
            format!("CREATE SCHEMA {path} OPTIONS (location = '{location}', default_table_expiration_days = 1)"),
            format!("CREATE TABLE {path}.customers (customer_id INT64, region STRING) AS SELECT * FROM UNNEST([STRUCT<INT64, STRING>(1, 'north'), (2, 'south'), (3, 'north')])"),
            format!("CREATE TABLE {path}.orders (order_id INT64, customer_id INT64, amount NUMERIC(18, 2), placed_at DATETIME) AS SELECT * FROM UNNEST([STRUCT<INT64, INT64, NUMERIC, DATETIME>(10, 1, 12.50, '2026-01-15 10:00:00'), (11, 1, 7.25, '2026-02-03 11:30:00'), (12, 2, 100.00, '2026-02-20 09:15:00'), (13, 3, 0.10, '2026-03-01 00:00:00')])"),
            format!("CREATE TABLE {path}.kinds AS SELECT DATE '2026-03-04' AS d, TIME '12:34:56.789' AS t, DATETIME '2026-03-04 05:06:07.123456' AS ts, TIMESTAMP '2026-03-04 05:06:07+02' AS tz, CAST(12345.67 AS NUMERIC) AS n, CAST('1.5' AS BIGNUMERIC) AS bn, MAKE_INTERVAL(1, 2, 3) AS iv, [1, 3] AS arr, STRUCT(7 AS a, 'seven' AS b) AS pair, JSON '{{\"a\": 1}}' AS js, true AS b, b'\\x01\\x02' AS bin, ST_GEOGPOINT(1, 2) AS g"),
        ];
        let mut throwaway = Throwaway {
            schema: path.clone(),
            _one_at_a_time: None,
            dropping: None,
        };
        for (index, statement) in statements.iter().enumerate() {
            run_query(&client, statement)
                .await
                .map_err(|error| format!("{statement}: {error}"))?;
            throwaway.dropping = throwaway.dropping.take().or(armed.take().filter(|_| index == 0));
        }
        let connection = open_connection(&ConnectionConfig::BigQuery {
            project: None,
            location: Some(location.clone()),
            service_account_key: Some(sqlload_auth::auth::models::Secret(key)),
            credentials_path: None,
            impersonate_service_account: None,
            base_url: None,
            storage_url: None,
        })
        .await
        .map_err(|error| error.to_string())?;
        Ok(Some(Warehouse {
            connection,
            shop: dataset,
            _held: Held::Throwaway(throwaway),
            observer: Box::new(BigQueryJobs {
                client,
                location,
                since_ms: now_ms(),
            }),
        }))
    }
    .boxed_local()
}

impl Observe for BigQueryJobs {
    fn ended<'a>(&'a self, sql: &'a str) -> LocalBoxFuture<'a, Result<Option<String>, String>> {
        async move {
            let statement = format!(
                "SELECT state, error_result.reason AS reason FROM `region-{}`.INFORMATION_SCHEMA.JOBS_BY_USER \
                 WHERE creation_time >= TIMESTAMP_MILLIS({}) AND job_type = 'QUERY' AND query = {} \
                 ORDER BY creation_time DESC LIMIT 1",
                self.location,
                self.since_ms,
                quoted(sql)
            );
            let record = first_record(|| async {
                let found = sqlload::bigquery_api::main::jobs::run_query::run_query(
                    &self.client,
                    &statement,
                )
                .await
                .map_err(|error| error.to_string())?;
                Ok(found
                    .rows
                    .first()
                    .filter(|row| row[0].as_deref() == Some("DONE"))
                    .map(|row| {
                        row.iter()
                            .flatten()
                            .cloned()
                            .collect::<Vec<_>>()
                            .join(" ")
                    }))
            })
            .await?;
            record
                .map(Some)
                .ok_or_else(|| format!("BigQuery records no finished job for {sql:?}"))
        }
        .boxed_local()
    }
}

impl LiveDatabricksSettings {
    fn from_env() -> Result<Self, String> {
        let host = live_setting("DATABRICKS_HOST")?;
        Ok(Self {
            host: format!(
                "https://{}",
                host.trim()
                    .trim_start_matches("https://")
                    .trim_end_matches('/')
            ),
            client_id: live_setting("DATABRICKS_CLIENT_ID")?,
            client_secret: live_setting("DATABRICKS_CLIENT_SECRET")?,
            warehouse_id: live_setting("DATABRICKS_WAREHOUSE_ID")?,
            http_path: live_setting("DATABRICKS_HTTP_PATH")?,
            catalog: plain(
                "SQLLOAD_DATABRICKS_CATALOG",
                std::env::var("SQLLOAD_DATABRICKS_CATALOG")
                    .unwrap_or_else(|_| "workspace".to_owned()),
                &['_'],
            )?,
        })
    }

    fn client(&self) -> Result<sqlload::databricks_api::models::DatabricksClient, String> {
        Ok(sqlload::databricks_api::models::DatabricksClient::new(
            sqlload_auth::http::main::http_client::build_http_client(
                &sqlload_auth::http::models::ConnectionCounter::default(),
            )
            .map_err(|error| error.to_string())?,
            &self.host,
            &self.warehouse_id,
            (
                &self.client_id,
                sqlload_auth::auth::models::Secret(self.client_secret.clone()),
            ),
        ))
    }
}

/// Live Databricks with the contract's tables in a throwaway schema under `SQLLOAD_DATABRICKS_SCHEMA`, on the shared SQL warehouse `DATABRICKS_WAREHOUSE_ID` (at `DATABRICKS_HTTP_PATH`) of `DATABRICKS_HOST`, signed in as the OAuth client `DATABRICKS_CLIENT_ID`, in catalog `SQLLOAD_DATABRICKS_CATALOG` (`workspace` when unset), when `SQLLOAD_QUERY_LIVE` names `databricks`. Nothing is dropped unless this setup created the schema.
pub(crate) fn databricks_live() -> LocalBoxFuture<'static, Result<Option<Warehouse>, String>> {
    async {
        let Some(()) = live_named(DATABRICKS_LIVE) else {
            return Ok(None);
        };
        use sqlload::databricks_api::main::execute_statement::execute_statement;
        let settings = LiveDatabricksSettings::from_env()?;
        let schema = throwaway_name("SQLLOAD_DATABRICKS_SCHEMA")?;
        let path = format!("`{}`.`{schema}`", settings.catalog);
        let one_at_a_time = one_databricks_case();
        let mut armed: Option<Dropping> = Some(Box::new({
                let (settings, path) = (settings.clone(), path.clone());
                move || {
                    async move {
                        execute_statement(
                            &settings.client()?,
                            &format!("DROP SCHEMA IF EXISTS {path} CASCADE"),
                        )
                        .await
                        .map(|_| ())
                        .map_err(|error| error.to_string())
                    }
                    .boxed()
                }
            }));
        let client = settings.client()?;
        let statements = [
            format!("CREATE SCHEMA {path}"),
            format!("CREATE TABLE {path}.customers (customer_id BIGINT, region STRING)"),
            format!("INSERT INTO {path}.customers VALUES (1, 'north'), (2, 'south'), (3, 'north')"),
            format!("CREATE TABLE {path}.orders (order_id BIGINT, customer_id BIGINT, amount DECIMAL(18, 2), placed_at TIMESTAMP_NTZ)"),
            format!("INSERT INTO {path}.orders VALUES (10, 1, 12.50, TIMESTAMP_NTZ'2026-01-15 10:00:00'), (11, 1, 7.25, TIMESTAMP_NTZ'2026-02-03 11:30:00'), (12, 2, 100.00, TIMESTAMP_NTZ'2026-02-20 09:15:00'), (13, 3, 0.10, TIMESTAMP_NTZ'2026-03-01 00:00:00')"),
            format!("CREATE TABLE {path}.kinds AS SELECT DATE'2026-03-04' AS d, TIMESTAMP_NTZ'2026-03-04 05:06:07.123456' AS ts, TIMESTAMP'2026-03-04 05:06:07+02:00' AS tz, CAST(12345.67 AS DECIMAL(18, 2)) AS n, array(1, 3) AS arr, named_struct('a', 7, 'b', 'seven') AS pair, map('k', 1) AS m, true AS b, X'0102' AS bin"),
        ];
        let mut throwaway = Throwaway {
            schema: path.clone(),
            _one_at_a_time: Some(one_at_a_time),
            dropping: None,
        };
        for (index, statement) in statements.iter().enumerate() {
            execute_statement(&client, statement)
                .await
                .map_err(|error| format!("{statement}: {error}"))?;
            throwaway.dropping = throwaway.dropping.take().or(armed.take().filter(|_| index == 0));
        }
        let connection = open_connection(&ConnectionConfig::Databricks {
            server_hostname: settings.host.clone(),
            client_id: Some(settings.client_id.clone()),
            client_secret: Some(sqlload_auth::auth::models::Secret(
                settings.client_secret.clone(),
            )),
            token: None,
            http_path: settings.http_path.clone(),
            catalog: settings.catalog.clone(),
            volume: None,
        })
        .await
        .map_err(|error| error.to_string())?;
        tokio::time::sleep(Duration::from_millis(2 * CLOCK_MARGIN_MS as u64)).await;
        Ok(Some(Warehouse {
            connection,
            shop: schema,
            _held: Held::Throwaway(throwaway),
            observer: Box::new(DatabricksHistory {
                settings,
                client,
                since_ms: now_ms() - CLOCK_MARGIN_MS,
            }),
        }))
    }
    .boxed_local()
}

impl DatabricksHistory {
    /// The id and state of the one `sqlload` SELECT in the warehouse's query history since the warehouse opened, once the history shows it finished, failed or cancelled; `None` while it does not yet, and an error when more than one matches. The history hides statement text, and the live Databricks cases run one at a time, so a case's own statement is the only such SELECT.
    async fn finished_id(&self, http: &reqwest::Client) -> Result<Option<String>, String> {
        let token =
            sqlload_auth::databricks_token::main::databricks_access_token::databricks_access_token(
                http,
                (
                    &self.settings.host,
                    &sqlload_auth::databricks_token::models::DatabricksSignIn::Oauth(
                        sqlload_auth::databricks_token::models::DatabricksOauth {
                            client_id: self.settings.client_id.clone(),
                            client_secret: sqlload_auth::auth::models::Secret(
                                self.settings.client_secret.clone(),
                            ),
                        },
                    ),
                ),
                &tokio::sync::Mutex::new(None),
                None,
            )
            .await
            .map_err(|error| error.to_string())?;
        let history: serde_json::Value = http
            .get(format!(
                "{}/api/2.0/sql/history/queries",
                self.settings.host
            ))
            .bearer_auth(token.expose())
            .query(&[
                (
                    "filter_by.warehouse_ids",
                    self.settings.warehouse_id.clone(),
                ),
                (
                    "filter_by.query_start_time_range.start_time_ms",
                    self.since_ms.to_string(),
                ),
                ("max_results", "1000".to_owned()),
            ])
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| format!("query history: {error}"))?
            .json()
            .await
            .map_err(|error| format!("query history: {error}"))?;
        let ours: Vec<&serde_json::Value> = history["res"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|entry| {
                entry["client_application"].as_str() == Some(SQLLOAD_CLIENT)
                    && entry["statement_type"].as_str() == Some("SELECT")
            })
            .collect();
        (ours.len() <= 1).then_some(()).ok_or_else(|| {
            format!(
                "the query history has {} sqlload SELECTs since the warehouse opened, not one",
                ours.len()
            )
        })?;
        Ok(ours
            .first()
            .filter(|entry| {
                matches!(
                    entry["status"].as_str(),
                    Some("FINISHED" | "FAILED" | "CANCELED")
                )
            })
            .and_then(|entry| entry["query_id"].as_str())
            .map(str::to_owned))
    }
}

impl Observe for DatabricksHistory {
    fn ended<'a>(&'a self, sql: &'a str) -> LocalBoxFuture<'a, Result<Option<String>, String>> {
        async move {
            let http = reqwest::Client::new();
            let id = first_record(|| self.finished_id(&http))
                .await?
                .ok_or_else(|| {
                    format!("the Databricks query history has no finished run of {sql:?}")
                })?;
            let statement =
                sqlload::databricks_api::main::poll_statement::poll_statement(&self.client, &id)
                    .await
                    .map_err(|error| format!("statement {id}: {error}"))?;
            Ok(statement["status"]["state"].as_str().map(str::to_owned))
        }
        .boxed_local()
    }
}
