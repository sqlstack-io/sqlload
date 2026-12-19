//! The tables and views `include` matches, as source tables from the catalog's `information_schema`.

use std::collections::{BTreeMap, BTreeSet};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};

use crate::databricks_api::main::execute_statement::execute_statement;
use crate::databricks_source::_helpers::query::{quote_identifier, quote_text};
use crate::databricks_source::_helpers::type_map::source_column;
use crate::databricks_source::constants::{INFORMATION_SCHEMA, NOT_NULLABLE};
use crate::databricks_source::errors::DatabricksSourceError;
use crate::databricks_source::models::DatabricksReader;
use crate::postgres_source::models::SourceTable;

/// The reader's catalog's tables and views whose `schema.table` matches `include` and not `exclude` (exactly, as Unity Catalog stores names, lower-cased), sorted: three metadata queries, for the tables, the columns of the schemas they are in, and their primary keys.
pub(crate) async fn catalog_tables(
    reader: &DatabricksReader,
    (include, exclude): (&[String], &[String]),
) -> Result<Vec<SourceTable>, DatabricksSourceError> {
    let listed = execute_statement(&reader.client, &tables_query(&reader.catalog)).await?;
    let tables = listed_tables(&listed.rows, (include, exclude))?;
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    let (columns, keys) = described_queries(&reader.catalog, &tables);
    let columns = execute_statement(&reader.client, &columns).await?;
    let keys = execute_statement(&reader.client, &keys).await?;
    Ok(describe_tables(tables, (&columns.rows, &keys.rows))
        .into_values()
        .collect())
}

/// One row of a metadata query, each value as text, `None` for NULL.
pub(crate) type TextRow = Vec<Option<String>>;

/// The listed tables, by `(schema, table)`, before their columns and keys.
pub(crate) type ListedTables = BTreeMap<(String, String), SourceTable>;

/// The query listing `catalog`'s tables and views, with their comments, outside `information_schema`.
pub(crate) fn tables_query(catalog: &str) -> String {
    format!(
        "SELECT table_schema, table_name, comment FROM {} WHERE table_schema <> {} ORDER BY table_schema, table_name",
        information_schema(catalog, "tables"),
        quote_text(INFORMATION_SCHEMA)
    )
}

/// `catalog`'s `information_schema` view `view`.
fn information_schema(catalog: &str, view: &str) -> String {
    format!("{}.{INFORMATION_SCHEMA}.{view}", quote_identifier(catalog))
}

/// The tables `rows`, the answer to [`tables_query`], list whose `schema.table` matches `include` and not `exclude`, without their columns.
pub(crate) fn listed_tables(
    rows: &[TextRow],
    (include, exclude): (&[String], &[String]),
) -> Result<ListedTables, DatabricksSourceError> {
    let (included, excluded) = (matcher(include)?, matcher(exclude)?);
    let mut tables: ListedTables = BTreeMap::new();
    for row in rows {
        let (Some(schema), Some(name)) = (text(row, 0), text(row, 1)) else {
            continue;
        };
        let qualified = format!("{schema}.{name}");
        if !included.is_match(&qualified) || excluded.is_match(&qualified) {
            continue;
        }
        tables.insert(
            (schema.clone(), name.clone()),
            SourceTable {
                split_pages: None,
                schema,
                name,
                columns: Vec::new(),
                primary_key: Vec::new(),
                indexed_columns: Vec::new(),
                estimated_rows: -1,
                estimated_bytes: -1,
                comment: text(row, 2).filter(|comment| !comment.is_empty()),
                listed_keys: Vec::new(),
                other_location: None,
            },
        );
    }
    Ok(tables)
}

/// The queries for the columns of the schemas `tables` are in, and for their primary keys' columns, in `catalog`.
pub(crate) fn described_queries(catalog: &str, tables: &ListedTables) -> (String, String) {
    let schemas: BTreeSet<&str> = tables.keys().map(|(schema, _)| schema.as_str()).collect();
    let within = schemas
        .iter()
        .map(|schema| quote_text(schema))
        .collect::<Vec<String>>()
        .join(", ");
    let columns = format!(
        "SELECT table_schema, table_name, column_name, full_data_type, is_nullable FROM {} WHERE table_schema IN ({within}) ORDER BY table_schema, table_name, ordinal_position",
        information_schema(catalog, "columns")
    );
    let keys = format!(
        "SELECT k.table_schema, k.table_name, k.column_name FROM {} AS c JOIN {} AS k ON k.constraint_catalog = c.constraint_catalog AND k.constraint_schema = c.constraint_schema AND k.constraint_name = c.constraint_name WHERE c.constraint_type = 'PRIMARY KEY' AND k.table_schema IN ({within}) ORDER BY k.table_schema, k.table_name, k.ordinal_position",
        information_schema(catalog, "table_constraints"),
        information_schema(catalog, "key_column_usage")
    );
    (columns, keys)
}

/// `tables` given the columns and primary keys the answers to [`described_queries`] list.
pub(crate) fn describe_tables(
    mut tables: ListedTables,
    (columns, keys): (&[TextRow], &[TextRow]),
) -> ListedTables {
    for row in columns {
        if let (Some(table), Some(name), Some(sql_type)) = (
            table_key(row).and_then(|key| tables.get_mut(&key)),
            text(row, 2),
            text(row, 3),
        ) {
            let nullable = text(row, 4).is_none_or(|nullable| nullable != NOT_NULLABLE);
            table
                .columns
                .push(source_column(&name, &sql_type, nullable));
        }
    }
    for row in keys {
        if let (Some(table), Some(column)) = (
            table_key(row).and_then(|key| tables.get_mut(&key)),
            text(row, 2),
        ) {
            table.primary_key.push(column);
        }
    }
    tables
}

/// Query table `name`, its columns `(name, type)` as its query's result gives them, each nullable.
pub(crate) fn query_source_table(name: &str, columns: &[(String, String)]) -> SourceTable {
    SourceTable {
        split_pages: None,
        schema: String::new(),
        name: name.to_owned(),
        columns: columns
            .iter()
            .map(|(column, sql_type)| source_column(column, sql_type, true))
            .collect(),
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    }
}

/// The `(schema, table)` the row's first two values name.
fn table_key(row: &[Option<String>]) -> Option<(String, String)> {
    Some((text(row, 0)?, text(row, 1)?))
}

/// The row's value at `index`, when it has one.
fn text(row: &[Option<String>], index: usize) -> Option<String> {
    row.get(index).cloned().flatten()
}

/// One glob set for `schema.table` patterns, matched exactly.
fn matcher(patterns: &[String]) -> Result<GlobSet, DatabricksSourceError> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        let glob = GlobBuilder::new(pattern).build().map_err(|error| {
            DatabricksSourceError::Invalid(format!("invalid table pattern {pattern:?}: {error}"))
        })?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|error| DatabricksSourceError::Invalid(error.to_string()))
}
