//! The warehouses the query contract runs on, each set up with the same tables.

use arrow_array::RecordBatch;
use futures_util::StreamExt;
use sqlload::project::models::ConnectionConfig;
use sqlload::query::errors::QueryError;
use sqlload::query::main::open_connection::open_connection;
use sqlload::query::main::query::query;
use sqlload::query::models::{Connection, Param, QueryOptions};
use sqlload_testkit::postgres::constants::{DATABASE, PASSWORD, USER};
use sqlload_testkit::postgres::main::connect::connect;
use sqlload_testkit::postgres::main::start_postgres::start_postgres;
use sqlload_testkit::postgres::models::Postgres;

/// A warehouse with the contract's tables, and a query connection to it.
pub struct Warehouse {
    pub kind: Kind,
    pub connection: Connection,
    /// Keeps the Postgres container or the DuckDB file alive.
    _held: Held,
    /// A separate writable Postgres client, to look at the server's own view of a query.
    pub observer: Option<tokio_postgres::Client>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Postgres,
    DuckDb,
}

#[allow(dead_code)]
enum Held {
    Postgres(Postgres),
    DuckDb(tempfile::TempDir),
}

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
  i8 bigint, iv interval, arr integer[], pair shop.pair, js jsonb, b boolean, by bytea, u uuid,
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
CREATE TABLE shop.kinds (
  d DATE, t TIME, ts TIMESTAMP, tz TIMESTAMPTZ,
  n18 DECIMAL(18, 2), n38 DECIMAL(38, 10), h HUGEINT, uh UHUGEINT, ub UBIGINT,
  iv INTERVAL, arr INTEGER[], pair STRUCT(a INTEGER, b VARCHAR), m MAP(VARCHAR, INTEGER), js JSON,
  b BOOLEAN, by BLOB, u UUID, ttz TIMETZ, bits BIT
);
INSERT INTO shop.kinds VALUES (
  DATE '2026-03-04', TIME '12:34:56.789', TIMESTAMP '2026-03-04 05:06:07.123456', TIMESTAMPTZ '2026-03-04 05:06:07+02',
  12345.67, 1234567890123456789012345678.0123456789,
  170141183460469231731687303715884105727, 340282366920938463463374607431768211455, 18446744073709551615,
  INTERVAL '1 year 2 months 3 days 04:05:06.789', [1, NULL, 3], {'a': 7, 'b': 'seven'}, MAP {'k': 1}, '{\"a\": 1}',
  true, '\\x01\\x02'::BLOB, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '12:34:56+02'::TIMETZ, '0101'::BIT
), (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
";

/// A warehouse of `kind` with the contract's tables.
pub async fn warehouse(kind: Kind) -> Warehouse {
    match kind {
        Kind::Postgres => {
            let postgres = start_postgres().await.expect("start Postgres");
            let client = connect(&postgres).await.expect("connect");
            client.batch_execute(SHOP).await.expect("shop tables");
            client.batch_execute(POSTGRES_TYPES).await.expect("type table");
            let config: ConnectionConfig = toml::from_str(&format!(
                "kind = 'postgres'\nhost = '{}'\nport = {}\nuser = '{USER}'\npassword = '{PASSWORD}'\ndbname = '{DATABASE}'\nsslmode = 'disable'\n",
                postgres.host, postgres.port
            ))
            .expect("connection");
            let connection = open_connection(&config).await.expect("open");
            Warehouse {
                kind,
                connection,
                observer: Some(client),
                _held: Held::Postgres(postgres),
            }
        }
        Kind::DuckDb => {
            let folder = tempfile::tempdir().expect("folder");
            let path = folder.path().join("shop.duckdb");
            let writer = duckdb::Connection::open(&path).expect("create file");
            writer.execute_batch(SHOP).expect("shop tables");
            writer.execute_batch(DUCKDB_TYPES).expect("type table");
            drop(writer);
            let config: ConnectionConfig = toml::from_str(&format!(
                "kind = 'duckdb'\ndatabase = '{}'\n",
                path.display()
            ))
            .expect("connection");
            let connection = open_connection(&config).await.expect("open");
            Warehouse {
                kind,
                connection,
                observer: None,
                _held: Held::DuckDb(folder),
            }
        }
    }
}

/// Every batch of `sql` run with `params`, or the error it ended with.
pub async fn run(
    warehouse: &Warehouse,
    sql: &str,
    params: &[Param],
    options: QueryOptions,
) -> Result<(arrow_schema::SchemaRef, Vec<RecordBatch>), QueryError> {
    let mut stream = query(&warehouse.connection, sql, params, options).await?;
    let schema = stream.schema();
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch?);
    }
    Ok((schema, batches))
}

/// Each row of `batches`, every value as Arrow displays it (`NULL` for null).
pub fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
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
