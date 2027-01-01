# Contributing

## Checks

```sh
make check            # fmt, clippy, fensu
make test-unit
make test-containers  # needs Docker (Redpanda, Postgres, SeaweedFS)
make test-python      # builds the sqlload extension into .venv and runs its tests
```

`make check-ci` is what CI runs, and must be clean, including fensu with 0 faults.

The quickstart page's output blocks come from real runs. `make test-unit` runs its playground
sections and `make test-containers` its Postgres section, and both fail when the page differs from
the run; `SQLLOAD_UPDATE_DOCS=1 cargo test -p sqlload --test playground` (with
`--features container-tests` for Postgres, and `-- --test-threads=1` so the two sections don't
write the page at once) rewrites the blocks from the run instead.

The `sqlload::query` contract (`cargo test -p sqlload --features container-tests --test query`)
runs on Postgres in a container and on DuckDB, and on live BigQuery and Databricks only when
`SQLLOAD_QUERY_LIVE` names them (`bigquery`, `databricks`, or both, comma-separated). Each live
case creates a throwaway dataset or schema named after `SQLLOAD_BIGQUERY_DATASET` or
`SQLLOAD_DATABRICKS_SCHEMA` (each must start with `sqlload_`) with the contract's tables, and
drops it when the case ends. Sign-in comes from `GCP_BQ_SANDBOX_SA_KEY`, and from
`DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_WAREHOUSE_ID`, `DATABRICKS_CLIENT_ID` and
`DATABRICKS_CLIENT_SECRET`. The deadline and cancel cases check each service's own record of the
statement: BigQuery's `INFORMATION_SCHEMA.JOBS_BY_USER`, and the Databricks statement found in
the warehouse's query history. The live Databricks cases run one at a time, because the history
hides statement text. CI runs no live cases.

The unit and container tests, and `make test-python` (the wheel includes ODBC), link the ODBC source against unixODBC's `libodbc.so`, and the
container tests also need the PostgreSQL ODBC driver: `unixodbc-dev odbc-postgresql` on Debian and Ubuntu, `unixodbc psqlodbc`
with Homebrew.

## Files a warehouse reads itself never pass through SQLLoad

When a files source loads into a warehouse that reads files itself (Snowflake), the warehouse
reads the files: in place under an external stage, or uploaded unchanged to its internal stage
with `copy_to_internal_stage = true`. SQLLoad never downloads, decodes and re-uploads them.

The one exception is a column masked with `hmac`: its key must never appear in SQL, so SQLLoad
reads those files and masks the column itself. The plan warns when this happens. Files on an SFTP
server are not an exception: no warehouse reads SFTP, so they never had a direct route, and
`plan` shows them read over SFTP.

A table with a `transform` (from 0.52.0) is read by SQLLoad too, since its Python function runs on
each file's rows before they load: `reader_offer` gives the reason `transform <function> runs on
each file`, and `plan_route` takes the same path as for `hmac`. Without a `transform`, nothing else
changes, and the route test below still checks that only `hmac` reaches SQLLoad's reader among the
settings it plans.

A JSON or NDJSON table whose `flatten` flattens objects is read by SQLLoad, as a table with `unnest`
or `row_id` is: its rows change shape before they load, and `reader_offer` gives the reason `the
table flattens objects into columns, which SQLLoad does`.

A table with a `parse` is read by SQLLoad too: its formats are tried in turn and times without an
offset read in a time zone, which no warehouse does exactly alike. `reader_offer` gives the reason
`parse runs on <columns>`.

A column that loads under another name than its files give it (`naming`, `rename` or numbering) is
no reason to read the files: each direct route selects it by its name in the files and loads it
under its own (`f."Order ID"` into `order_id`; a repeated CSV header by its place).

Anything else fails rather than falling back to SQLLoad:

- Files no external stage covers fail the plan, and the error says how to fix it.
- Files the warehouse cannot load exactly fail the plan.
- A later batch the warehouse cannot load exactly fails the load.

These checks enforce the rule:

- The fensu rule `XSL002` (`fensu_rules/loader_reads.py`) checks three things:
  - `read_files` is called only from `loader/_helpers/sources.rs`.
  - `Step::FileReader` is built only in routing's `loader_reads`.
  - `plan_route` sends a warehouse destination without `hmac` to `warehouse_reads`, and that function never reaches the reader.
- The route test `given_files_a_warehouse_reads_itself_when_planning_every_format_type_and_strategy_then_only_hmac_reaches_sqlloads_reader`
  plans every format, type and write strategy, unmasked, hashed, `hmac`-masked and with a renamed
  column, and checks that only `hmac` reaches SQLLoad's reader.

Warehouse-specific code lives in `crates/sqlload/src/adapters` (fensu rule `XSL001`).
