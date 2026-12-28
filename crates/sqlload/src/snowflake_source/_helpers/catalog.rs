//! Catalog rows and described query columns as source tables.

use std::collections::BTreeMap;

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};

use crate::postgres_source::models::{PgType, SourceColumn, SourceTable};
use crate::snowflake_source::_helpers::type_map::{loaded_name, natural_type};
use crate::snowflake_source::_helpers::unload_query::{in_database, subquery, table_name};
use crate::snowflake_source::constants::{
    CATALOG_COLUMNS, CATALOG_NOT_NULL, CATALOG_SCHEMA, DESCRIBED_NOT_NULL, SHOW_ROWS_MAX,
};
use crate::snowflake_source::errors::SnowflakeSourceError;
use crate::sql_api::models::SqlRows;

/// A case-insensitive matcher for `SCHEMA.TABLE` patterns such as `MARTS.*`.
pub(crate) fn table_matcher(patterns: &[String]) -> Result<GlobSet, SnowflakeSourceError> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        let glob = GlobBuilder::new(pattern)
            .case_insensitive(true)
            .build()
            .map_err(|error| {
                SnowflakeSourceError::Invalid(format!("invalid table pattern {pattern:?}: {error}"))
            })?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|error| SnowflakeSourceError::Invalid(error.to_string()))
}

/// Catalog rows grouped into tables, keeping those `include` matches and `exclude` does not.
pub(crate) fn catalog_tables(
    rows: &SqlRows,
    include: &GlobSet,
    exclude: &GlobSet,
) -> Vec<SourceTable> {
    let mut tables: BTreeMap<(String, String), SourceTable> = BTreeMap::new();
    for row in &rows.rows {
        let cell = |index: usize| row.get(index).cloned().flatten();
        let text = |index: usize| cell(index).unwrap_or_default();
        let number = |index: usize| cell(index).and_then(|value| catalog_number(&value));
        let (schema, name) = (text(0), text(1));
        let qualified = format!("{schema}.{name}");
        if !include.is_match(&qualified) || exclude.is_match(&qualified) {
            continue;
        }
        let data_type = text(3);
        let type_text = match data_type.as_str() {
            "NUMBER" => format!(
                "NUMBER({},{})",
                number(4).unwrap_or(38),
                number(5).unwrap_or(0)
            ),
            "TEXT" | "VARCHAR" => match number(6) {
                Some(length) => format!("VARCHAR({length})"),
                None => "VARCHAR".to_owned(),
            },
            _ => data_type,
        };
        let table = tables
            .entry((schema.clone(), name.clone()))
            .or_insert_with(|| SourceTable {
                split_pages: None,
                schema,
                name,
                columns: Vec::new(),
                primary_key: Vec::new(),
                indexed_columns: Vec::new(),
                estimated_rows: number(8).unwrap_or(-1),
                estimated_bytes: number(9).unwrap_or(-1),
                comment: cell(10).filter(|comment| !comment.trim().is_empty()),
                listed_keys: Vec::new(),
                other_location: None,
            });
        table.columns.push(source_column(
            &text(2),
            &type_text,
            text(7) != CATALOG_NOT_NULL,
        ));
    }
    tables.into_values().collect()
}

/// The tables and views that `SHOW TABLES` and `SHOW VIEWS` list, still without columns, keeping those `include` matches and `exclude` does not, sorted by schema and name; `None` when a listing may have been cut short at Snowflake's row cap.
pub(crate) fn listed_tables(
    listings: &[SqlRows],
    include: &GlobSet,
    exclude: &GlobSet,
) -> Option<Vec<SourceTable>> {
    let mut tables: BTreeMap<(String, String), SourceTable> = BTreeMap::new();
    for listing in listings {
        if listing.rows.len() >= SHOW_ROWS_MAX {
            return None;
        }
        for row in &listing.rows {
            let text = |column: &str| listing.value(row, column).unwrap_or_default().to_owned();
            let number = |column: &str| {
                listing
                    .value(row, column)
                    .and_then(catalog_number)
                    .unwrap_or(-1)
            };
            let (schema, name) = (text("schema_name"), text("name"));
            let qualified = format!("{schema}.{name}");
            if schema == CATALOG_SCHEMA
                || !include.is_match(&qualified)
                || exclude.is_match(&qualified)
            {
                continue;
            }
            let table = SourceTable {
                split_pages: None,
                schema: schema.clone(),
                name: name.clone(),
                columns: Vec::new(),
                primary_key: Vec::new(),
                indexed_columns: Vec::new(),
                estimated_rows: number("rows"),
                estimated_bytes: number("bytes"),
                comment: Some(text("comment")).filter(|comment| !comment.trim().is_empty()),
                listed_keys: Vec::new(),
                other_location: None,
            };
            tables.insert((schema, name), table);
        }
    }
    Some(tables.into_values().collect())
}

/// The columns `DESCRIBE TABLE` or `DESCRIBE RESULT` lists, in order.
pub(crate) fn described_columns(described: &SqlRows) -> Vec<SourceColumn> {
    described
        .rows
        .iter()
        .map(|row| {
            let text = |column: &str| described.value(row, column).unwrap_or_default();
            source_column(
                text("name"),
                text("type"),
                text("null?") != DESCRIBED_NOT_NULL,
            )
        })
        .collect()
}

/// `DESCRIBE TABLE "<schema>"."<table>"`, in `database` when set, which lists `table`'s columns.
pub(crate) fn describe_statement(database: Option<&str>, table: &SourceTable) -> String {
    format!("DESCRIBE TABLE {}", table_name(database, table))
}

/// `SHOW <objects> IN DATABASE [<database>] LIMIT 10000`, listing the `objects` (`TABLES` or `VIEWS`) of `database`, a quoted identifier, else the session's current database's.
pub(crate) fn show_statement(objects: &str, database: Option<&str>) -> String {
    let named = in_database(database);
    let named = named.strip_suffix('.').map(|name| format!(" {name}"));
    format!(
        "SHOW {objects} IN DATABASE{} LIMIT {SHOW_ROWS_MAX}",
        named.unwrap_or_default()
    )
}

/// Every table and view column of `database`, a quoted identifier (the session's current database when `None`), from its `information_schema`, with each table's size and comment, by table and column position.
pub(crate) fn catalog_statement(database: Option<&str>) -> String {
    let views = in_database(database);
    format!(
        "SELECT {CATALOG_COLUMNS} FROM {views}information_schema.columns c JOIN {views}information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name WHERE c.table_schema <> '{CATALOG_SCHEMA}' ORDER BY c.table_schema, c.table_name, c.ordinal_position"
    )
}

/// `table` with the columns `described`, its `DESCRIBE TABLE`, lists; a table with none fails, as a view whose underlying table was dropped describes.
pub(crate) fn described_table(
    mut table: SourceTable,
    described: &SqlRows,
) -> Result<SourceTable, SnowflakeSourceError> {
    table.columns = described_columns(described);
    match table.columns.is_empty() {
        true => Err(SnowflakeSourceError::Invalid(format!(
            "{}.{} has no columns, as for a view whose underlying table was dropped",
            table.schema, table.name
        ))),
        false => Ok(table),
    }
}

/// The statements that describe query `sql`'s result without reading rows, run in order in one session: `SELECT * FROM (<sql>) LIMIT 0`, then `DESCRIBE RESULT LAST_QUERY_ID()`, whose rows are the columns.
pub(crate) fn query_table_statements(sql: &str) -> Vec<String> {
    vec![
        format!("SELECT * FROM {} LIMIT 0", subquery(sql)),
        "DESCRIBE RESULT LAST_QUERY_ID()".to_owned(),
    ]
}

/// Query table `name`, its columns as `described`, its `DESCRIBE RESULT`, lists them.
pub(crate) fn query_source_table(name: &str, described: &SqlRows) -> SourceTable {
    SourceTable {
        split_pages: None,
        schema: String::new(),
        name: name.to_owned(),
        columns: described_columns(described),
        primary_key: Vec::new(),
        indexed_columns: Vec::new(),
        estimated_rows: -1,
        estimated_bytes: -1,
        comment: None,
        listed_keys: Vec::new(),
        other_location: None,
    }
}

/// A column of Snowflake type `type_text`, loaded under its lower-case name when it is a plain upper-case identifier.
pub(crate) fn source_column(name: &str, type_text: &str, nullable: bool) -> SourceColumn {
    let loaded = loaded_name(name);
    SourceColumn {
        source_spelling: (loaded != name).then(|| name.to_owned()),
        repeat_of: None,
        name: loaded,
        postgres_type: type_text.to_owned(),
        pg_type: PgType::Other,
        column_type: natural_type(type_text),
        nullable,
    }
}

/// A catalog count or size; `None` when the catalog has none, as for a view.
fn catalog_number(value: &str) -> Option<i64> {
    match value.parse::<i64>() {
        Ok(number) => Some(number),
        Err(_) => None,
    }
}

/// Whether `SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE'` shows the session folding quoted identifiers to upper case.
pub(crate) fn folds_quoted(shown: &SqlRows) -> bool {
    shown.rows.iter().any(|row| {
        shown
            .value(row, "value")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    })
}

/// `table` as a session that folds quoted identifiers reads it: there `"id"` names whichever column is `ID` ignoring case, so where two columns' names differ only in case, as `"id"` and `"ID"` do, each that isn't the upper-case one would be read with another's values; its type is why it can't be read, which fails the plan naming it.
pub(crate) fn folded_table(mut table: SourceTable) -> SourceTable {
    let spelling = |column: &SourceColumn| {
        column
            .source_spelling
            .clone()
            .unwrap_or_else(|| column.name.clone())
    };
    let names: Vec<String> = table.columns.iter().map(spelling).collect();
    for (column, name) in table.columns.iter_mut().zip(&names) {
        let upper = name.to_uppercase();
        let shared = names
            .iter()
            .any(|other| other != name && other.to_uppercase() == upper);
        if shared && *name != upper {
            column.column_type = Err(format!(
                "the session sets QUOTED_IDENTIFIERS_IGNORE_CASE, where \"{name}\" and another column of the table both name {upper}, so SQLLoad can't read \"{name}\" apart from it; exclude it with excluded_columns, rename it, or read the table in a session that doesn't set the parameter"
            ));
        }
    }
    table
}
