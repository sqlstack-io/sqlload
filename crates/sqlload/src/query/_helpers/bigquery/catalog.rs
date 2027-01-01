//! The datasets, tables and columns a BigQuery connection can read.

use crate::query::_helpers::bigquery::session::BigQueryQuery;
use crate::query::errors::QueryError;
use crate::query::models::{SchemaInfo, TableDescription, TableInfo};

fn not_yet() -> QueryError {
    QueryError::Sql {
        message: "BigQuery's catalog is not readable through queries yet".to_owned(),
        code: None,
    }
}

pub(crate) async fn schemas(_session: &BigQueryQuery) -> Result<Vec<SchemaInfo>, QueryError> {
    Err(not_yet())
}

pub(crate) async fn tables(
    _session: &BigQueryQuery,
    _schema: &str,
) -> Result<Vec<TableInfo>, QueryError> {
    Err(not_yet())
}

pub(crate) async fn describe(
    _session: &BigQueryQuery,
    _schema: &str,
    _table: &str,
) -> Result<TableDescription, QueryError> {
    Err(not_yet())
}
