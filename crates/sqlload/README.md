# sqlload

SQL data loading tooling.

> Commands, configuration, the library API and behaviour can change without notice between
> releases, and there is no support or stability guarantee, except for the `sqlload::query`
> module below.

```sh
cargo install sqlload
```

The library is the engine behind the `sqlload` command; build without default features to leave
out the command-line dependencies.

| Feature | Default | What it adds |
|---------|---------|--------------|
| `cli` | yes | The `sqlload` executable and its command-line parsing. |
| `duckdb` | yes | DuckDB as a destination, compiled from its bundled source. |
| `kafka` | yes | Exporter configurations, which read Kafka topics, through a bundled librdkafka. Without it nothing links librdkafka, and an exporter configuration fails to parse, saying so. |
| `ssl`, `ssl-vendored`, `sasl` | no | TLS (with system or built-in OpenSSL) and SASL in librdkafka, when `kafka` is on. |
| `odbc` | no | ODBC sources, through the system driver manager. |

## Stable: `sqlload::query`

`sqlload::query` runs read-only queries and lists the catalog on a warehouse connection, keeping
the warehouse's own types as Arrow. Its public names and behaviour are stable: a release that
breaks them says so in its notes, and CI checks the module's API against the previous commit.
SQLLoad is before 1.0, so each release is a minor one (0.y to 0.y+1); pin `sqlload` to the minor
version you build against. The module returns `arrow` types, so an `arrow` major upgrade in
SQLLoad also changes it.

```rust,ignore
use futures_util::StreamExt;
use sqlload::query::main::{open_connection::open_connection, query::query};
use sqlload::query::models::{Param, QueryOptions};

let connection = open_connection(&config).await?; // a ConnectionConfig from the project file
let mut rows = query(&connection, "SELECT * FROM shop.orders WHERE id = $1", &[Param::Int64(7)], QueryOptions::default()).await?;
while let Some(batch) = rows.next().await {
    let batch = batch?; // an arrow RecordBatch
}
```

- Postgres, BigQuery, Databricks SQL warehouses, DuckDB database files and MotherDuck (through
  DuckDB's own extension) connect; other kinds are refused with the reason.
- A query is one statement, and a trailing `;` is fine. Parameters are `$1`, `$2` and so on.
  A wrong count fails before the statement runs.
- `QueryOptions` takes a deadline and a `CancelHandle`. Either stops the statement on the
  warehouse; dropping the stream does too.
- Each column keeps its exact Arrow type. A type Arrow has none for comes back as the
  warehouse's exact text, and its field's metadata names the type (`sqlload.source_type`) and
  marks it text (`sqlload.as_text = "true"`).
- Statements run read-only: in a read-only transaction on Postgres, and on DuckDB only a
  statement DuckDB's own parser reads as one `SELECT` (with `WITH`, `FROM`, `VALUES`, `SHOW`,
  `DESCRIBE` and `SUMMARIZE` queries), on a file opened read-only. Its table functions are
  those that read or generate rows (`read_*`, `*_scan`, `duckdb_*`, `pragma_*`, `parquet_*`,
  `range`, `generate_series`, `unnest`, `glob`, `json_each`, `json_tree`); others, such as
  `enable_logging`, are refused. A write to the database or a file is refused. Like a load of
  the same file, a query may make DuckDB install and load one of its own extensions, such as
  `icu` for time zones or `httpfs` for a URL. A view or table macro stored in the database file
  is expanded after these checks, so query only files you trust.
- On BigQuery, a free dry run must read the statement as a `SELECT` before the query job runs,
  and the rows come through the Storage Read API in the statement's own order. On Databricks,
  the statement must start with `SELECT`, `WITH`, `VALUES`, `TABLE` or `FROM`, and `DESCRIBE
  QUERY` must accept it; its result downloads as Arrow. Databricks has no `TIME` type, so a
  `Param::Time` binds as text, and an interval parameter holds either months or days and time.
- `list_schemas`, `list_tables` and `describe_table` give the same column types `query` does.
- Build a connection from a project file, so libpq's service file and `PG*` environment
  defaults apply as they do for loads. `ConnectionConfig` is the project file's type and is not
  part of the stable API: new connection kinds and settings are added to it in any release.
