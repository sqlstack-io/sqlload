//! A `session` source's query tables from the column names its caller gave (`PlanOptions::session_columns`).

use crate::loader::constants::UNTYPED_SESSION_COLUMN;
use crate::postgres_source::models::{PgType, SourceColumn, SourceTable};
use crate::project::models::SourceConfig;

/// One table per query table of `source`, its columns `names`, untyped.
pub(in crate::session_source) fn named_tables(
    source: &SourceConfig,
    names: &[String],
) -> Vec<SourceTable> {
    source
        .tables
        .iter()
        .filter(|(_, table)| table.sql.is_some())
        .map(|(name, _)| SourceTable {
            schema: String::new(),
            name: name.clone(),
            columns: named_columns(names),
            primary_key: Vec::new(),
            indexed_columns: Vec::new(),
            estimated_rows: -1,
            estimated_bytes: -1,
            split_pages: None,
            comment: None,
            listed_keys: Vec::new(),
            other_location: None,
        })
        .collect()
}

/// A query table's columns the caller named, untyped.
fn named_columns(names: &[String]) -> Vec<SourceColumn> {
    names.iter().map(String::as_str).map(named_column).collect()
}

/// A query table's column the caller named, untyped.
fn named_column(name: &str) -> SourceColumn {
    SourceColumn {
        name: name.to_owned(),
        postgres_type: String::new(),
        pg_type: PgType::Other,
        column_type: Err(UNTYPED_SESSION_COLUMN.to_owned()),
        nullable: true,
        source_spelling: None,
        repeat_of: None,
    }
}
