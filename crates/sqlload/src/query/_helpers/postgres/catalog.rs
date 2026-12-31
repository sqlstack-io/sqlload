//! A Postgres connection's catalog: its schemas, their tables, and a table's columns as a query reads them.

use arrow_schema::Field;

use crate::query::_helpers::postgres::session::{PostgresQuery, prepare, quoted, sql_error};
use crate::query::errors::QueryError;
use crate::query::models::{SchemaInfo, TableDescription, TableInfo, TableKind};

/// Schemas the user may use, without `pg_*` and `information_schema`.
pub(crate) async fn schemas(session: &PostgresQuery) -> Result<Vec<SchemaInfo>, QueryError> {
    let _busy = session.busy.lock().await;
    let rows = session
        .client
        .query(
            "SELECT nspname::text FROM pg_catalog.pg_namespace \
             WHERE nspname NOT LIKE 'pg\\_%' AND nspname <> 'information_schema' \
             AND has_schema_privilege(oid, 'USAGE') ORDER BY 1",
            &[],
        )
        .await
        .map_err(|error| sql_error(&error))?;
    Ok(rows
        .iter()
        .map(|row| SchemaInfo { name: row.get(0) })
        .collect())
}

/// Tables, partitioned tables, views, materialized views and foreign tables in `schema`.
pub(crate) async fn tables(
    session: &PostgresQuery,
    schema: &str,
) -> Result<Vec<TableInfo>, QueryError> {
    let _busy = session.busy.lock().await;
    let rows = session
        .client
        .query(
            "SELECT c.relname::text, c.relkind::text FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind IN ('r', 'p', 'v', 'm', 'f') ORDER BY 1",
            &[&schema],
        )
        .await
        .map_err(|error| sql_error(&error))?;
    Ok(rows
        .iter()
        .map(|row| TableInfo {
            schema: schema.to_owned(),
            name: row.get(0),
            kind: kind(row.get::<_, String>(1).as_str()),
        })
        .collect())
}

/// `schema.table`'s kind and columns, from the fields its `SELECT *` prepares to.
pub(crate) async fn describe(
    session: &PostgresQuery,
    schema: &str,
    table: &str,
) -> Result<TableDescription, QueryError> {
    let _busy = session.busy.lock().await;
    let found = session
        .client
        .query_opt(
            "SELECT c.relkind::text FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p', 'v', 'm', 'f')",
            &[&schema, &table],
        )
        .await
        .map_err(|error| sql_error(&error))?;
    let Some(found) = found else {
        return Err(QueryError::Sql {
            message: format!("no table or view {schema}.{table}"),
            code: Some("42P01".to_owned()),
        });
    };
    let sql = format!("SELECT * FROM {}.{}", quoted(schema), quoted(table));
    let prepared = prepare(session, &sql, &[]).await?;
    let columns: Vec<Field> = prepared
        .schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    Ok(TableDescription {
        schema: schema.to_owned(),
        name: table.to_owned(),
        kind: kind(found.get::<_, String>(0).as_str()),
        columns,
    })
}

fn kind(relkind: &str) -> TableKind {
    match relkind {
        "v" => TableKind::View,
        "m" => TableKind::MaterializedView,
        "f" => TableKind::ForeignTable,
        _ => TableKind::Table,
    }
}
