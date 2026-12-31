//! Why a query or a catalog call failed.

/// Why a query or a catalog call failed. New reasons may be added in a minor release, so match with a `_` arm.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum QueryError {
    /// The connection could not be opened, or is not one a query can use.
    #[error("{0}")]
    Connect(String),
    /// The warehouse refused or failed the statement; `code` is its own error code, such as Postgres's SQLSTATE, when it gives one.
    #[error("{message}")]
    Sql {
        message: String,
        code: Option<String>,
    },
    /// The statement uses a different number of parameters than the call passed.
    #[error(
        "the statement uses {expected} parameter(s) ($1 to ${expected}), but {given} were passed"
    )]
    ParamCount { expected: usize, given: usize },
    /// The statement would write, and a query only reads.
    #[error("a query only reads, so the warehouse refused this statement: {0}")]
    ReadOnly(String),
    /// The query ran past its deadline and was cancelled on the warehouse.
    #[error("the query ran past its deadline and was cancelled")]
    DeadlineExceeded,
    /// The query was cancelled through its cancel handle, or its stream was dropped.
    #[error("the query was cancelled")]
    Cancelled,
    /// A value could not be read into its column's type.
    #[error("{0}")]
    Decode(String),
}
