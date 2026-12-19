//! The tables and views `include` matches, as source tables from DuckDB's catalog functions.

use std::collections::BTreeMap;

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};

use crate::duckdb_source::_helpers::query::subquery;
use crate::duckdb_source::_helpers::type_map::source_column;
use crate::duckdb_source::constants::{CATALOG_QUERIES, NOT_NULL, TRUE_TEXT};
use crate::duckdb_source::errors::DuckDbSourceError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::SourceConfig;

/// Rows of text values, `None` for `NULL`.
pub(crate) type TextRows = Vec<Vec<Option<String>>>;

/// The queries that find `source`'s tables, all run on one connection: [`CATALOG_QUERIES`] when it has `include` patterns, then a `DESCRIBE` of each query table as a load wraps it, so it reads no rows.
pub(crate) fn catalog_queries(source: &SourceConfig) -> Vec<String> {
    let catalog = match source.include.is_empty() {
        true => 0,
        false => CATALOG_QUERIES.len(),
    };
    CATALOG_QUERIES[..catalog]
        .iter()
        .map(|query| (*query).to_owned())
        .chain(
            query_tables(source)
                .iter()
                .map(|(_, sql)| format!("DESCRIBE SELECT * FROM {}", subquery(sql))),
        )
        .collect()
}

/// `source`'s tables from `answers` to [`catalog_queries`]: every table and view whose `schema.table` matches `include` and not `exclude`, then one table per query table, its columns those `DESCRIBE` gave. A query that failed, by its index, fails naming its query table.
pub(crate) fn answered_tables(
    source: &SourceConfig,
    answers: Result<Vec<TextRows>, (usize, DuckDbSourceError)>,
) -> Result<Vec<SourceTable>, DuckDbSourceError> {
    let named = query_tables(source);
    let catalog = match source.include.is_empty() {
        true => 0,
        false => CATALOG_QUERIES.len(),
    };
    let answers = answers.map_err(|(index, error)| {
        match index
            .checked_sub(catalog)
            .and_then(|query| named.get(query))
        {
            Some((name, _)) => DuckDbSourceError::Invalid(format!("query table {name}: {error}")),
            None => error,
        }
    })?;
    let (listed, described) = answers.split_at(catalog.min(answers.len()));
    let mut tables: Vec<SourceTable> = match catalog {
        0 => Vec::new(),
        _ => catalog_tables(listed, (&source.include, &source.exclude))?,
    };
    for ((name, _), rows) in named.iter().zip(described) {
        tables.push(SourceTable {
            split_pages: None,
            schema: String::new(),
            name: (*name).clone(),
            columns: described_columns(rows)
                .iter()
                .map(|(column, data_type, nullable)| source_column(column, data_type, *nullable))
                .collect(),
            primary_key: Vec::new(),
            indexed_columns: Vec::new(),
            estimated_rows: -1,
            estimated_bytes: -1,
            comment: None,
            listed_keys: Vec::new(),
            other_location: None,
        });
    }
    Ok(tables)
}

/// Each of `source`'s query tables: its name and its `sql`.
fn query_tables(source: &SourceConfig) -> Vec<(&String, &str)> {
    source
        .tables
        .iter()
        .filter_map(|(name, table)| Some((name, table.sql.as_deref()?)))
        .collect()
}

/// The database's tables and views whose `schema.table` matches `include` and not `exclude` (exactly, as DuckDB keeps names), sorted, from the answers to `CATALOG_QUERIES` in order: the tables and views, their columns, and their primary keys.
pub(crate) fn catalog_tables(
    answers: &[TextRows],
    (include, exclude): (&[String], &[String]),
) -> Result<Vec<SourceTable>, DuckDbSourceError> {
    let (included, excluded) = (matcher(include)?, matcher(exclude)?);
    let [listed, columns, keys] = answers else {
        return Err(DuckDbSourceError::Invalid(format!(
            "the catalog answered {} of its {} queries",
            answers.len(),
            CATALOG_QUERIES.len()
        )));
    };
    let text = |row: &[Option<String>], index: usize| {
        row.get(index).cloned().flatten().unwrap_or_default()
    };
    let mut tables: BTreeMap<(String, String), SourceTable> = BTreeMap::new();
    for row in listed {
        let (schema, name) = (text(row, 0), text(row, 1));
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
                estimated_rows: text(row, 3).parse().unwrap_or(-1),
                estimated_bytes: -1,
                comment: Some(text(row, 2)).filter(|comment| !comment.is_empty()),
                listed_keys: Vec::new(),
                other_location: None,
            },
        );
    }
    for row in columns {
        if let Some(table) = tables.get_mut(&(text(row, 0), text(row, 1))) {
            let nullable = text(row, 4) == TRUE_TEXT;
            table
                .columns
                .push(source_column(&text(row, 2), &text(row, 3), nullable));
        }
    }
    for row in keys {
        if let Some(table) = tables.get_mut(&(text(row, 0), text(row, 1))) {
            table.primary_key.push(text(row, 2));
        }
    }
    Ok(tables.into_values().collect())
}

/// Each result column a `DESCRIBE` answered: its name, DuckDB type and whether it may be NULL.
pub(crate) fn described_columns(rows: &TextRows) -> Vec<(String, String, bool)> {
    rows.iter()
        .map(|row| {
            let text = |index: usize| row.get(index).cloned().flatten();
            (
                text(0).unwrap_or_default(),
                text(1).unwrap_or_default(),
                text(2).is_none_or(|null| null != NOT_NULL),
            )
        })
        .collect()
}

/// One glob set for `schema.table` patterns, matched exactly.
fn matcher(patterns: &[String]) -> Result<GlobSet, DuckDbSourceError> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        let glob = GlobBuilder::new(pattern).build().map_err(|error| {
            DuckDbSourceError::Invalid(format!("invalid table pattern {pattern:?}: {error}"))
        })?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|error| DuckDbSourceError::Invalid(error.to_string()))
}
