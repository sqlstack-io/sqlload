use arrow_schema::DataType;
use futures_util::future::LocalBoxFuture;
use sqlload::query::errors::QueryError;
use sqlload::query::models::{Connection, Param, TableKind};
use sqlload_testkit::postgres::models::Postgres;

/// A warehouse with the contract's tables, and a query connection to it.
pub(crate) struct Warehouse {
    pub(crate) connection: Connection,
    /// Keeps the Postgres container or the DuckDB file alive.
    pub(crate) _held: Held,
    /// A separate writable Postgres client, to look at the server's own view of a query.
    pub(crate) observer: Option<tokio_postgres::Client>,
}

#[allow(dead_code)]
pub(crate) enum Held {
    Postgres(Box<Postgres>),
    DuckDb(tempfile::TempDir),
    BigQuery(Box<sqlload_testkit::fake_bigquery::models::FakeBigQuery>),
    Databricks(Box<sqlload_testkit::fake_databricks::models::FakeDatabricks>),
    /// A live warehouse, which holds nothing here.
    Live,
}

/// Sets up a warehouse with the contract's tables.
pub(crate) type Open = fn() -> LocalBoxFuture<'static, Result<Warehouse, String>>;

/// A column's expected Arrow type and, where it has one, the source type its metadata names and whether it is text.
pub(crate) struct Expected {
    pub(crate) name: &'static str,
    pub(crate) data_type: DataType,
    /// Whether the column's type matches `data_type`, exactly or in the parts the contract fixes.
    pub(crate) same: fn(&DataType, &DataType) -> bool,
    pub(crate) source: Option<&'static str>,
    pub(crate) as_text: bool,
    pub(crate) extension: Option<&'static str>,
}

pub(crate) struct TypesTestCase {
    pub(crate) description: &'static str,
    pub(crate) open: Open,
    /// The columns of `shop.kinds`, in order.
    pub(crate) expected_columns: Vec<Expected>,
    /// First-row values, as Arrow displays them, of the columns only this warehouse has.
    pub(crate) expected_values: &'static [(&'static str, &'static str)],
}

pub(crate) struct AnswerTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    /// Every row as Arrow displays it, leaving out the columns compared as numbers.
    pub(crate) expected_rows: &'static [&'static [&'static str]],
    /// Row, column and value of each cell compared as a number, as the warehouses print averages differently.
    pub(crate) expected_numbers: &'static [(usize, usize, f64)],
}

pub(crate) struct ParameterTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) params: Vec<Param>,
    /// The first value as Arrow displays it, `None` where only success is checked, or the error.
    pub(crate) expected_outcome: Result<Option<&'static str>, QueryError>,
}

pub(crate) struct CatalogTestCase {
    pub(crate) description: &'static str,
    pub(crate) open: Open,
    /// A schema the listing includes.
    pub(crate) expected_schema: &'static str,
    /// The tables of `shop`, in order.
    pub(crate) expected_tables: &'static [(&'static str, TableKind)],
}

pub(crate) struct WriteTestCase {
    pub(crate) description: &'static str,
    pub(crate) open: Open,
    /// Statements that write, each refused as read-only.
    pub(crate) statements: &'static [&'static str],
    /// SQL hiding a write after a first statement, each refused as more than one statement before any runs.
    pub(crate) several: &'static [&'static str],
    /// Rows `shop.customers` still has afterwards.
    pub(crate) expected_count: &'static str,
    /// Files none of the statements may have written.
    pub(crate) expected_absent: &'static [&'static str],
}

/// A column the query reads as text, from a statement ending in `;` and a comment.
pub(crate) struct TextCastTestCase {
    pub(crate) description: &'static str,
    pub(crate) open: Open,
    pub(crate) sql: &'static str,
    /// The value as Arrow displays it.
    pub(crate) expected_value: &'static str,
    /// Whether the column is marked as the warehouse's text.
    pub(crate) expected_as_text: bool,
}

pub(crate) struct StatementTestCase {
    pub(crate) description: &'static str,
    pub(crate) open: Open,
    /// A statement that runs long, or returns many rows, on this warehouse.
    pub(crate) sql: &'static str,
    /// The error the stream ends with.
    pub(crate) expected_error: QueryError,
}

/// How a BigQuery query whose job never finishes is stopped, and the error it ends with.
pub(crate) struct BigQueryStopTestCase {
    pub(crate) description: &'static str,
    pub(crate) deadline: std::time::Duration,
    pub(crate) cancel_after: std::time::Duration,
    pub(crate) expected_error: Option<QueryError>,
    /// How many running jobs the fake saw cancelled.
    pub(crate) expected_cancelled: usize,
}

/// A statement run on the fake BigQuery: its rows or error, how many jobs.insert requests it sent (dry run included), and the first parameter of the last.
pub(crate) struct BigQueryReadTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) params: Vec<Param>,
    pub(crate) expected_rows: Result<Vec<Vec<String>>, QueryError>,
    pub(crate) expected_requests: usize,
    pub(crate) expected_parameter: serde_json::Value,
}

/// What the Storage Read API sends for a query's result, and the batch the query streams from it, or the error it ends with.
pub(crate) struct BigQueryTypesTestCase {
    pub(crate) description: &'static str,
    /// The dry run's schema fields.
    pub(crate) fields: serde_json::Value,
    pub(crate) sent: arrow_array::RecordBatch,
    pub(crate) expected_batch: Result<arrow_array::RecordBatch, QueryError>,
}

/// Answers placed on the fake Databricks, by the statement it sees: its `DESCRIBE QUERY` columns (name and type text) and its Arrow result.
pub(crate) type DatabricksAnswers = Vec<(
    &'static str,
    Vec<(&'static str, &'static str)>,
    Vec<arrow_array::RecordBatch>,
)>;

/// A statement run on the fake Databricks: its rows or error, the statements it sent after the connection's time-zone probe, the `disposition` of every request including the probe's, and the parameters of the last.
pub(crate) struct DatabricksReadTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) params: Vec<Param>,
    /// What the fake answers, by the statement it sees: its `DESCRIBE QUERY` columns and its one batch of rows.
    pub(crate) answers: DatabricksAnswers,
    pub(crate) expected_rows: Result<Vec<Vec<String>>, QueryError>,
    pub(crate) expected_statements: Vec<&'static str>,
    pub(crate) expected_dispositions: Vec<&'static str>,
    pub(crate) expected_parameters: serde_json::Value,
}

/// A query on the fake Databricks whose statement keeps running, stopped by a cancel or its deadline: its error and how many statements the fake saw cancelled.
pub(crate) struct DatabricksStopTestCase {
    pub(crate) description: &'static str,
    pub(crate) deadline: std::time::Duration,
    pub(crate) cancel_after: std::time::Duration,
    pub(crate) expected_error: Option<QueryError>,
    pub(crate) expected_cancelled: usize,
}

/// What Databricks sends for a query's result, the statement it runs once columns read as text are cast, and the batch the query streams.
pub(crate) struct DatabricksTypesTestCase {
    pub(crate) description: &'static str,
    pub(crate) described: Vec<(&'static str, &'static str)>,
    pub(crate) sent: Vec<arrow_array::RecordBatch>,
    pub(crate) expected_statement: &'static str,
    pub(crate) expected_batch: arrow_array::RecordBatch,
}

/// A query on a live warehouse, reading no table: the Arrow type of each column and each row as Arrow displays it, or the error it ends with.
pub(crate) struct LiveTestCase {
    pub(crate) description: &'static str,
    pub(crate) sql: &'static str,
    pub(crate) params: Vec<Param>,
    pub(crate) deadline: Option<std::time::Duration>,
    pub(crate) expected_answer: Result<(Vec<DataType>, Vec<Vec<&'static str>>), QueryError>,
}
