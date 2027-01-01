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
