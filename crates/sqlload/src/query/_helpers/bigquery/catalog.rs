//! The datasets, tables and columns a BigQuery connection can read, through BigQuery's metadata calls and a dry run, none of which scans or bills anything.

use arrow_schema::Field;

use crate::bigquery_api::main::catalog::list_dataset_locations::list_dataset_locations;
use crate::bigquery_api::main::catalog::list_tables::list_tables;
use crate::bigquery_api::main::catalog::table_metadata::table_metadata;
use crate::bigquery_api::main::jobs::dry_run_job::dry_run_job;
use crate::query::_helpers::bigquery::columns::field;
use crate::query::_helpers::bigquery::session::{BigQueryQuery, api_error};
use crate::query::errors::QueryError;
use crate::query::models::{SchemaInfo, TableDescription, TableInfo, TableKind};

/// The connection project's datasets a query can read: those in the connection's location when it names one (BigQuery runs a job in one location only), else all of them.
pub(crate) async fn schemas(session: &BigQueryQuery) -> Result<Vec<SchemaInfo>, QueryError> {
    let client = &session.client;
    let listed = list_dataset_locations(client, &client.project)
        .await
        .map_err(api_error)?;
    let mut names: Vec<String> = listed
        .into_iter()
        .filter(|(_, location)| in_location(location.as_deref(), client.location()))
        .map(|(name, _)| name)
        .collect();
    names.sort();
    Ok(names.into_iter().map(|name| SchemaInfo { name }).collect())
}

/// The tables, views, materialized views, snapshots and external tables in `schema`.
pub(crate) async fn tables(
    session: &BigQueryQuery,
    schema: &str,
) -> Result<Vec<TableInfo>, QueryError> {
    let client = &session.client;
    let mut listed = list_tables(client, (&client.project, schema))
        .await
        .map_err(api_error)?;
    listed.sort();
    Ok(listed
        .into_iter()
        .map(|(name, kind_name)| TableInfo {
            schema: schema.to_owned(),
            name,
            kind: kind(&kind_name),
        })
        .collect())
}

/// `schema.table`'s kind and the columns its `SELECT *` returns, read from a dry run as a query's are.
pub(crate) async fn describe(
    session: &BigQueryQuery,
    schema: &str,
    table: &str,
) -> Result<TableDescription, QueryError> {
    let client = &session.client;
    let Some(metadata) = table_metadata(client, (&client.project, schema, table))
        .await
        .map_err(api_error)?
    else {
        return Err(QueryError::Sql {
            message: format!("no table or view {schema}.{table}"),
            code: Some("notFound".to_owned()),
        });
    };
    let sql = format!(
        "SELECT * FROM {}.{}.{}",
        quoted(&client.project),
        quoted(schema),
        quoted(table)
    );
    let query = serde_json::json!({ "query": sql, "useLegacySql": false });
    let planned = dry_run_job(client, &query).await.map_err(api_error)?;
    let columns = planned["statistics"]["query"]["schema"]["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(field)
        .collect::<Result<Vec<Field>, QueryError>>()?;
    Ok(TableDescription {
        schema: schema.to_owned(),
        name: table.to_owned(),
        kind: kind(metadata["type"].as_str().unwrap_or_default()),
        columns,
    })
}

/// Whether a dataset kept in `dataset` is readable by jobs running in `connection`; BigQuery names locations in any case (`EU`, `eu`), and a side that names none does not narrow.
pub(crate) fn in_location(dataset: Option<&str>, connection: Option<&str>) -> bool {
    match (dataset, connection) {
        (Some(dataset), Some(connection)) => dataset.eq_ignore_ascii_case(connection),
        _ => true,
    }
}

/// `name` as a GoogleSQL quoted identifier.
pub(crate) fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// A `tables.list` or `tables.get` type as a table kind; `TABLE`, `SNAPSHOT` and any type BigQuery adds later are tables.
pub(crate) fn kind(type_name: &str) -> TableKind {
    match type_name {
        "VIEW" => TableKind::View,
        "MATERIALIZED_VIEW" => TableKind::MaterializedView,
        "EXTERNAL" => TableKind::ForeignTable,
        _ => TableKind::Table,
    }
}
