use std::path::Path;
use std::sync::Arc;

use crate::adapters::contract::models::TableName;
use crate::adapters::session::errors::SessionError;
use crate::adapters::session::models::Primitive;
use crate::sql_api::models::SqlRows;

/// One session on the caller's connection, SQLLoad's alone until its last handle drops: SQLLoad may set session parameters on it (Snowflake's `TIMEZONE`) and runs one table's load on it, holding that table's temporary tables and transactions; every call blocks, and SQLLoad makes them from a blocking thread.
pub trait CallerSession: Send + Sync + std::fmt::Debug {
    /// Run one statement in autocommit. SQLLoad sends its own `BEGIN`, `COMMIT` and `ROLLBACK`, which the session runs as written, so a transaction spans the statements between them.
    fn execute(&self, statement: &str) -> Result<(), SessionError>;

    /// Run exactly this one query and return its rows, each value as text and `None` for NULL; a Snowflake session runs nothing else in between, as SQLLoad reads a `SHOW`'s rows with `RESULT_SCAN(LAST_QUERY_ID())` in its next query.
    fn query_text(&self, query: &str) -> Result<Vec<Vec<Option<String>>>, SessionError>;

    /// Run exactly this one query and return its column names with its rows, each value as text and `None` for NULL; a Databricks session reads results such as `COPY INTO`'s and `SHOW EXTERNAL LOCATIONS`' by name. With a DB-API cursor: the names in `cursor.description`.
    fn query_named(&self, query: &str) -> Result<SqlRows, SessionError> {
        let _ = query;
        Err(SessionError::new(
            "this session cannot name a result's columns",
        ))
    }

    /// Run `statement` with `data` as its input: a Postgres `COPY ... FROM STDIN (FORMAT binary)`, or a ClickHouse `INSERT INTO ... FORMAT ArrowStream`.
    fn copy_in(&self, statement: &str, data: &[u8]) -> Result<(), SessionError> {
        let _ = (statement, data);
        Err(SessionError::new("this session cannot run COPY FROM STDIN"))
    }

    /// Run one statement whose `?` placeholders take `parameters` in order (DuckDB and MotherDuck sessions), so values such as a bucket's keys never appear in SQL text; the caller must not log them.
    fn execute_bound(&self, statement: &str, parameters: &[String]) -> Result<(), SessionError> {
        let _ = (statement, parameters);
        Err(SessionError::new("this session cannot bind parameters"))
    }

    /// Run `statement`, a ClickHouse `INSERT ... SELECT` whose `{name:Type}` placeholders take `parameters` (each `param_<name>` and its value), and return the rows it wrote, from the query's summary.
    fn write_rows(
        &self,
        statement: &str,
        parameters: &[(String, String)],
    ) -> Result<u64, SessionError> {
        let _ = (statement, parameters);
        Err(SessionError::new(
            "this session cannot report the rows a statement wrote",
        ))
    }

    /// Run the BigQuery job `job`, a `jobs.insert` body (its `configuration`, and `jobReference.jobId` when set), in the session's project and location; wait until it is done and return its final resource, whose `status.errorResult` says whether it ran and whose `statistics` say what it did. A dry run (`configuration.dryRun`) returns at once with the query's schema. With google-cloud-bigquery: `client.create_job(job)`, then `result()` unless it is a dry run, then `_properties`.
    fn bigquery_job(&self, job: &serde_json::Value) -> Result<serde_json::Value, SessionError> {
        let _ = job;
        Err(SessionError::new("this session cannot run BigQuery jobs"))
    }

    /// `tables.get` for `table` (`database` its project, else the session's), or `None` when the table or its dataset does not exist. With google-cloud-bigquery: `client.get_table(...).to_api_repr()`, `NotFound` as `None`.
    fn bigquery_table(&self, table: &TableName) -> Result<Option<serde_json::Value>, SessionError> {
        let _ = table;
        Err(SessionError::new(
            "this session cannot read BigQuery tables' metadata",
        ))
    }

    /// Download every file of Snowflake stage folder `stage_path`, such as `@~/sqlload_unload/<run>/`, into the existing local folder `into`, each under its own name (Snowflake sessions, for a `session` source's unload); SQLLoad removes the stage folder itself afterwards. With snowflake-connector-python: `cursor.execute("GET @~/sqlload_unload/<run>/ file://<into>/")`.
    fn stage_files(&self, stage_path: &str, into: &Path) -> Result<(), SessionError> {
        let _ = (stage_path, into);
        Err(SessionError::new(
            "this session cannot download a stage's files",
        ))
    }

    /// Run `query` with the client's bulk Arrow read and write its result into the existing local folder `into` as one or more Arrow IPC files (the IPC file format, `pyarrow.ipc.new_file`; uncompressed, LZ4 or Zstandard), even when it has no rows (BigQuery and Databricks sessions, for a `session` source's reads); the files keep the result's Arrow types as the client gives them, and SQLLoad reads every file in `into` by name order, then removes the folder. Stream it batch by batch rather than holding the whole result; a file with no batches reads as no rows, whatever its schema. Return the rows the client's own result says it holds, or `None` when the client can't say: SQLLoad fails the read, before publishing any of it, when it reads a different number from the files, and never runs the query a second time to count it. With google-cloud-bigquery, `rows = client.query(query).result()` (whose `total_rows` is the count), `batches = rows.to_arrow_iterable(bqstorage_client=bigquery_storage.BigQueryReadClient())`, which reads through the Storage Read API; open `writer = pyarrow.ipc.new_file(f"{into}/part-0.arrow", schema)` with the first batch's schema (`pyarrow.schema([])` when there is none), `writer.write_batch(batch)` for each batch, then `writer.close()`. With databricks-sql-connector, on a connection opened with `use_cloud_fetch=True`: `cursor.execute(query)`, `table = cursor.fetchmany_arrow(100_000)`, open the writer with `table.schema`, and while `table.num_rows` is not 0, `writer.write_table(table)` and fetch the next with `fetchmany_arrow`; then `writer.close()`.
    fn query_arrow(&self, query: &str, into: &Path) -> Result<Option<u64>, SessionError> {
        let _ = (query, into);
        Err(SessionError::new(
            "this session cannot read a query's result as Arrow",
        ))
    }

    /// Remove the empty folder `path` (`/Volumes/...`, no trailing `/`) of a Databricks volume (Databricks sessions, for the folders SQLLoad stages each load's files in, which SQL's `REMOVE` leaves behind); a folder already gone is not an error, reported as not found. Fail, never delete recursively, when the folder still holds anything: SQLLoad removes a load's folder after each batch and relies on that failure while another batch is staged in it. With databricks-sdk: `WorkspaceClient().files.delete_directory(path)`, which refuses a folder that isn't empty.
    fn remove_volume_directory(&self, path: &str) -> Result<(), SessionError> {
        let _ = path;
        Err(SessionError::new(
            "this session cannot remove a volume's folders",
        ))
    }

    /// Load the zstd Parquet file at `file` into `table`, whose columns it names (BigQuery, ClickHouse and Databricks sessions, which load files through their own client); the table exists, and the load appends.
    fn load_parquet(&self, table: &TableName, file: &Path) -> Result<(), SessionError> {
        let _ = (table, file);
        Err(SessionError::new("this session cannot load Parquet files"))
    }
}

/// The caller's connection to the warehouse a target loads into, which opens SQLLoad's sessions on it.
pub trait CallerConnection: Send + Sync + std::fmt::Debug {
    /// A new session, in autocommit, whose current database is the one tables load into, never one the caller uses for other work at the same time; its last handle may drop on one of SQLLoad's async workers, so dropping it must not block for long.
    fn open(&self) -> Result<Arc<dyn CallerSession>, SessionError>;

    /// What the connection connects as, for the line a destination check prints, such as `alice as LOADER, warehouse LOAD_WH`.
    fn describe(&self) -> String;

    /// Whether the connection's sessions implement `primitive`, which SQLLoad checks before taking a route that needs it; none by default.
    fn supports(&self, primitive: Primitive) -> bool {
        let _ = primitive;
        false
    }
}
