//! A Databricks connection's catalog: the schemas of its Unity Catalog catalog, their tables, and a table's columns as a query reads them.

use crate::databricks_api::main::execute_statement::execute_statement;
use crate::query::_helpers::databricks::columns::field;
use crate::query::_helpers::databricks::session::{DatabricksQuery, api_error};
use crate::query::constants::DESCRIBE_QUERY;
use crate::query::errors::QueryError;
use crate::query::models::{SchemaInfo, TableDescription, TableInfo, TableKind};
use crate::sql_api::models::SqlRows;

/// The catalog's schemas, without `information_schema`.
pub(crate) async fn schemas(session: &DatabricksQuery) -> Result<Vec<SchemaInfo>, QueryError> {
    let sql = format!(
        "SELECT schema_name FROM {}.information_schema.schemata \
         WHERE schema_name <> 'information_schema' ORDER BY 1",
        quoted(&session.catalog)
    );
    let answer = rows(session, &sql).await?;
    Ok(answer
        .rows
        .into_iter()
        .filter_map(|row| row.into_iter().next().flatten())
        .map(|name| SchemaInfo { name })
        .collect())
}

/// The tables, views, materialized views, streaming and foreign tables in `schema`.
pub(crate) async fn tables(
    session: &DatabricksQuery,
    schema: &str,
) -> Result<Vec<TableInfo>, QueryError> {
    let sql = format!(
        "SELECT table_name, table_type FROM {}.information_schema.tables \
         WHERE table_schema = {} ORDER BY 1",
        quoted(&session.catalog),
        text(&schema.to_lowercase())
    );
    let answer = rows(session, &sql).await?;
    Ok(answer
        .rows
        .into_iter()
        .filter_map(|row| {
            let mut values = row.into_iter();
            let name = values.next().flatten()?;
            let kind_name = values.next().flatten().unwrap_or_default();
            Some(TableInfo {
                schema: schema.to_owned(),
                name,
                kind: kind(&kind_name),
            })
        })
        .collect())
}

/// `schema.table`'s kind and the columns its `SELECT *` returns, read with `DESCRIBE QUERY` as a query's are.
pub(crate) async fn describe(
    session: &DatabricksQuery,
    schema: &str,
    table: &str,
) -> Result<TableDescription, QueryError> {
    let sql = format!(
        "SELECT table_type FROM {}.information_schema.tables \
         WHERE table_schema = {} AND table_name = {}",
        quoted(&session.catalog),
        text(&schema.to_lowercase()),
        text(&table.to_lowercase())
    );
    let found = rows(session, &sql).await?;
    let Some(kind_name) = found.rows.into_iter().next() else {
        return Err(QueryError::Sql {
            message: format!("no table or view {schema}.{table}"),
            code: Some("42P01".to_owned()),
        });
    };
    let described = rows(
        session,
        &format!(
            "{DESCRIBE_QUERY}SELECT * FROM {}.{}.{}",
            quoted(&session.catalog),
            quoted(schema),
            quoted(table)
        ),
    )
    .await?;
    let columns: Vec<arrow_schema::Field> = described
        .rows
        .iter()
        .map(|row| {
            let name = row.first().cloned().flatten().unwrap_or_default();
            let type_text = row.get(1).cloned().flatten().unwrap_or_default();
            field(&name, &type_text, &session.zone)
        })
        .collect();
    Ok(TableDescription {
        schema: schema.to_owned(),
        name: table.to_owned(),
        kind: kind(
            kind_name
                .into_iter()
                .next()
                .flatten()
                .unwrap_or_default()
                .as_str(),
        ),
        columns,
    })
}

async fn rows(session: &DatabricksQuery, sql: &str) -> Result<SqlRows, QueryError> {
    let _busy = session.busy.lock().await;
    execute_statement(&session.client, sql)
        .await
        .map_err(api_error)
}

/// `name` in backticks, a backtick doubled, as Databricks reads a quoted identifier.
pub(crate) fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `value` as a Databricks string literal, `\` and `'` escaped with a backslash.
pub(crate) fn text(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// An `information_schema.tables` type as a table kind; managed and streaming tables, clones and any type Databricks adds later are tables.
pub(crate) fn kind(type_name: &str) -> TableKind {
    match type_name {
        "VIEW" => TableKind::View,
        "MATERIALIZED_VIEW" => TableKind::MaterializedView,
        "EXTERNAL" | "FOREIGN" => TableKind::ForeignTable,
        _ => TableKind::Table,
    }
}
