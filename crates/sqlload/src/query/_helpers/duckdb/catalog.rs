//! A DuckDB database's catalog: its schemas, their tables and views, and a table's columns as a query reads them.

use std::sync::{Arc, PoisonError};

use crate::query::_helpers::duckdb::run::run;
use crate::query::_helpers::duckdb::session::{DuckDbQuery, duckdb_error, values};
use crate::query::constants::VIEW_KIND;
use crate::query::errors::QueryError;
use crate::query::models::{Param, SchemaInfo, Stops, TableDescription, TableInfo, TableKind};

/// The tables and views in a schema, each with its kind.
const TABLES: &str = "SELECT table_name, 'table' FROM duckdb_tables() \
     WHERE database_name = current_database() AND schema_name = $1 AND NOT internal \
     UNION ALL SELECT view_name, 'view' FROM duckdb_views() \
     WHERE database_name = current_database() AND schema_name = $1 AND NOT internal \
     ORDER BY 1";

/// The database's schemas, without DuckDB's own `information_schema` and `pg_catalog`.
pub(crate) async fn schemas(session: &Arc<DuckDbQuery>) -> Result<Vec<SchemaInfo>, QueryError> {
    let rows = text_rows(
        session,
        "SELECT schema_name FROM duckdb_schemas() \
         WHERE database_name = current_database() AND NOT internal ORDER BY 1",
        Vec::new(),
    )
    .await?;
    Ok(rows
        .into_iter()
        .map(|mut row| SchemaInfo {
            name: row.remove(0),
        })
        .collect())
}

/// The tables and views in `schema`.
pub(crate) async fn tables(
    session: &Arc<DuckDbQuery>,
    schema: &str,
) -> Result<Vec<TableInfo>, QueryError> {
    let rows = text_rows(session, TABLES, vec![schema.to_owned()]).await?;
    Ok(rows
        .into_iter()
        .map(|row| TableInfo {
            schema: schema.to_owned(),
            name: row[0].clone(),
            kind: kind(&row[1]),
        })
        .collect())
}

/// `schema.table`'s kind and columns, from the schema an empty `SELECT *` of it streams.
pub(crate) async fn describe(
    session: &Arc<DuckDbQuery>,
    schema: &str,
    table: &str,
) -> Result<TableDescription, QueryError> {
    let found = text_rows(session, TABLES, vec![schema.to_owned()])
        .await?
        .into_iter()
        .find(|row| row[0] == table);
    let Some(found) = found else {
        return Err(QueryError::Sql {
            message: format!("no table or view {schema}.{table}"),
            code: None,
        });
    };
    let sql = format!("SELECT * FROM {}.{} LIMIT 0", quoted(schema), quoted(table));
    let stream = run(session.clone(), &sql, &[], Stops::default()).await?;
    let columns: Vec<arrow_schema::Field> = stream
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    Ok(TableDescription {
        schema: schema.to_owned(),
        name: table.to_owned(),
        kind: kind(&found[1]),
        columns,
    })
}

/// Each row of `sql`, every column as text.
async fn text_rows(
    session: &Arc<DuckDbQuery>,
    sql: &'static str,
    params: Vec<String>,
) -> Result<Vec<Vec<String>>, QueryError> {
    let session = session.clone();
    tokio::task::spawn_blocking(move || {
        let database = session
            .database
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut statement = database
            .connection()
            .prepare(sql)
            .map_err(|e| duckdb_error(&e))?;
        let bound: Vec<Param> = params.into_iter().map(Param::Text).collect();
        let mut rows = statement
            .query(duckdb::params_from_iter(values(&bound)))
            .map_err(|e| duckdb_error(&e))?;
        let mut out: Vec<Vec<String>> = Vec::new();
        while let Some(row) = rows.next().map_err(|e| duckdb_error(&e))? {
            let columns = row.as_ref().column_count();
            let mut values = Vec::with_capacity(columns);
            for index in 0..columns {
                values.push(row.get::<_, String>(index).map_err(|e| duckdb_error(&e))?);
            }
            out.push(values);
        }
        Ok(out)
    })
    .await
    .map_err(|error| QueryError::Sql {
        message: error.to_string(),
        code: None,
    })?
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn kind(kind: &str) -> TableKind {
    if kind == VIEW_KIND {
        TableKind::View
    } else {
        TableKind::Table
    }
}
