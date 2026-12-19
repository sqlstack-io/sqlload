//! A `session` source's reads on a caller's Databricks session: its catalog, the query describing a query table, and the query each read sends.

use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::session::models::SessionDestination;
use crate::databricks_source::_helpers::query::{select_query, subquery};
use crate::databricks_source::constants::{INTERVAL, NESTED_TYPES};
use crate::databricks_source::models::DatabricksReadRequest;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::{ReadColumn, SourceTable};

/// The Unity Catalog catalog a caller's Databricks `session` reads tables in: the connection's database, else the session's current catalog (`SELECT current_catalog()`).
pub(crate) async fn session_catalog_name(
    session: &SessionDestination,
) -> Result<String, LoaderError> {
    if let Some(catalog) = &session.database {
        return Ok(catalog.clone());
    }
    first_text(session, "SELECT current_catalog()".to_owned())
        .await?
        .ok_or_else(|| {
            LoaderError::Invalid("the caller's Databricks session names no catalog".to_owned())
        })
}

/// The first value of the first row `query` returns on `session`, as text.
pub(crate) async fn first_text(
    session: &SessionDestination,
    query: String,
) -> Result<Option<String>, LoaderError> {
    Ok(text_rows(session, query)
        .await?
        .first()
        .and_then(|row| row.first().cloned().flatten()))
}

/// The rows `query` returns on `session`, each value as text.
pub(crate) async fn text_rows(
    session: &SessionDestination,
    query: String,
) -> Result<Vec<Vec<Option<String>>>, LoaderError> {
    let answers = source_text_rows(session, vec![query])
        .await
        .map_err(|(_, error)| *error)?;
    Ok(answers.into_iter().next().unwrap_or_default())
}

/// `DESCRIBE QUERY SELECT * FROM (<sql>)`, whose rows are the result's columns (`col_name`, `data_type`, `comment`) as a load wraps query `sql`, without running it.
pub(crate) fn describe_query(sql: &str) -> String {
    format!("DESCRIBE QUERY SELECT * FROM {}", subquery(sql))
}

/// The columns `(name, type)` the rows of a [`describe_query`] list.
pub(crate) fn described_columns(rows: &[Vec<Option<String>>]) -> Vec<(String, String)> {
    rows.iter()
        .filter_map(|row| Some((row.first().cloned()??, row.get(1).cloned()??)))
        .collect()
}

/// The query a caller's session reads `request` with through its client: `select_query`'s, with each `ARRAY`, `MAP` and `STRUCT` column selected as its JSON text (`to_json`), and each `INTERVAL`, which loads only pinned, as its text (`CAST(... AS STRING)`), under its own name, as the Statement Execution API sends them, where a connector's Arrow results may send nested Arrow or Arrow intervals. Decimals (`DECIMAL(38, s)` included) and timestamps arrive as decimal128 and microseconds either way, which the source's conversion casts exactly.
pub(crate) fn session_select_query(catalog: &str, request: &DatabricksReadRequest<'_>) -> String {
    let mut columns: Vec<ReadColumn> = Vec::with_capacity(request.columns.len());
    for column in request.columns {
        let held = held_type(request.table, &column.name);
        let nested = NESTED_TYPES.iter().any(|start| held.starts_with(start));
        let selected = match (nested, held.starts_with(INTERVAL)) {
            (true, _) => format!("to_json({0}) AS {0}", column.expression),
            (false, true) => format!("CAST({0} AS STRING) AS {0}", column.expression),
            (false, false) => column.expression.clone(),
        };
        columns.push(ReadColumn {
            expression: selected,
            ..column.clone()
        });
    }
    select_query(
        catalog,
        &DatabricksReadRequest {
            columns: &columns,
            ..*request
        },
    )
}

/// The Databricks type `table` holds its column `name` in, upper-cased as the catalog's type map keeps it; empty when it has no such column.
fn held_type<'a>(table: &'a SourceTable, name: &str) -> &'a str {
    for column in &table.columns {
        if column.name == name {
            return column.postgres_type.as_str();
        }
    }
    ""
}
