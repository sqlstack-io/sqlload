//! What a query reads through and what it gives back.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::{Field, SchemaRef};
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::query::errors::QueryError;

/// An open connection that runs read-only queries and lists its catalog; one query runs on it at a time, and a second waits for the first's stream to end or be dropped.
#[derive(Debug, Clone)]
pub struct Connection {
    pub(crate) session: Arc<crate::query::types::Session>,
}

/// How long a query may run and what cancels it.
#[derive(Debug, Clone, Default)]
pub struct QueryOptions {
    /// When the query must have finished, its whole stream included; past it, the warehouse cancels the statement and the stream ends with [`QueryError::DeadlineExceeded`].
    pub deadline: Option<Instant>,
    /// Cancels the query from elsewhere; the stream then ends with [`QueryError::Cancelled`].
    pub cancel: Option<CancelHandle>,
}

/// Cancels a running query: on the warehouse, and in its stream. Clones cancel the same queries.
#[derive(Debug, Clone, Default)]
pub struct CancelHandle {
    pub(crate) token: CancellationToken,
}

impl CancelHandle {
    /// A handle nothing has cancelled yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cancels every query given this handle; a query given it later fails at once.
    pub fn cancel(&self) {
        self.token.cancel();
    }

    /// Whether [`cancel`](Self::cancel) was called.
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }
}

/// A value bound to a statement's `$1`, `$2` and so on, in order.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Param {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    /// A decimal as exact text, such as `"-12.50"`.
    Decimal(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(chrono::NaiveDate),
    Time(chrono::NaiveTime),
    Timestamp(chrono::NaiveDateTime),
    /// An instant; it binds as a zoned timestamp.
    TimestampTz(chrono::DateTime<chrono::Utc>),
    Interval {
        months: i32,
        days: i32,
        microseconds: i64,
    },
}

/// A query's rows as Arrow record batches, in order. Its schema is known before the first batch; dropping it cancels the query.
#[derive(Debug)]
pub struct QueryStream {
    pub(crate) schema: SchemaRef,
    pub(crate) batches: mpsc::Receiver<Result<RecordBatch, QueryError>>,
    pub(crate) _cancel_on_drop: DropGuard,
}

impl QueryStream {
    /// The columns every batch has, with their exact Arrow types; see the module's notes on columns read as text.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl futures_util::Stream for QueryStream {
    type Item = Result<RecordBatch, QueryError>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.batches.poll_recv(context)
    }
}

/// A schema the connection can read.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SchemaInfo {
    pub name: String,
}

/// What a listed table is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableKind {
    Table,
    View,
    MaterializedView,
    ForeignTable,
}

/// A table or view in a schema.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TableInfo {
    pub schema: String,
    pub name: String,
    pub kind: TableKind,
}

/// A table's columns, with the Arrow fields a `select *` of it returns.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TableDescription {
    pub schema: String,
    pub name: String,
    pub kind: TableKind,
    pub columns: Vec<Field>,
}

/// When a running query stops early: at its deadline, or once its token, which only it holds, is cancelled by a cancel or a dropped stream.
#[derive(Debug, Clone, Default)]
pub(crate) struct Stops {
    pub(crate) deadline: Option<Instant>,
    pub(crate) cancel: CancellationToken,
}
