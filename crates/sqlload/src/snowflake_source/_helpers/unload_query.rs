//! The `SELECT` an unload writes as Parquet.

use crate::postgres_source::models::SourceTable;
use crate::snowflake_source::_helpers::type_map::{quote_identifier, unload_expression};
use crate::snowflake_source::main::unloaded_column::unloaded_column;
use crate::snowflake_source::models::UnloadRequest;

/// The quoted identifier `database` and a dot (`"DB".`), to qualify a name with; empty for `None`, which leaves it in the session's current database.
pub(crate) fn in_database(database: Option<&str>) -> String {
    database
        .map(|database| format!("{database}."))
        .unwrap_or_default()
}

/// `table` as `"<schema>"."<table>"`, qualified with the quoted identifier `database` when set ([`in_database`]).
pub(crate) fn table_name(database: Option<&str>, table: &SourceTable) -> String {
    format!(
        "{}{}.{}",
        in_database(database),
        quote_identifier(&table.schema),
        quote_identifier(&table.name)
    )
}

/// `SELECT <expression> AS "SQLLOAD_COLUMN_<n>", ... FROM <table or (query)> [WHERE <filter>]`: each read column under its [place's name](unloaded_column), times and timestamps as whole microseconds; or why a column cannot be read.
pub(crate) fn unload_query(request: &UnloadRequest<'_>) -> Result<String, String> {
    let mut items: Vec<String> = Vec::with_capacity(request.columns.len());
    for (index, column) in request.columns.iter().enumerate() {
        let type_text = request
            .table
            .columns
            .iter()
            .find(|source| source.name == column.name)
            .map(|source| source.postgres_type.as_str())
            .ok_or_else(|| format!("{} is not a column of the source", column.name))?;
        let expression = unload_expression(type_text, &column.output, &column.expression)
            .ok_or_else(|| {
                format!(
                    "{} has type {type_text}, which cannot be read as {}",
                    column.name, column.output
                )
            })?;
        items.push(format!(
            "{expression} AS {}",
            quote_identifier(&unloaded_column(index))
        ));
    }
    let from = match request.sql {
        Some(sql) => subquery(sql),
        None => table_name(request.database, request.table),
    };
    let filter = request
        .filter
        .map(|filter| format!(" WHERE {filter}"))
        .unwrap_or_default();
    Ok(format!("SELECT {} FROM {from}{filter}", items.join(", ")))
}

/// `SELECT COUNT(*) FROM <table or (query)> WHERE <filter>`, the table (in `database` when set) and query written as `unload_query` writes them: how many rows `filter` selects.
pub(crate) fn count_query(
    database: Option<&str>,
    (table, sql): (&SourceTable, Option<&str>),
    filter: &str,
) -> String {
    let from = match sql {
        Some(sql) => subquery(sql),
        None => table_name(database, table),
    };
    format!("SELECT COUNT(*) FROM {from} WHERE {filter}")
}

/// Query `sql` in parentheses, as a `FROM` item: without its final semicolons, and closed on a line of its own so a trailing `--` comment ends first.
pub(crate) fn subquery(sql: &str) -> String {
    let body = sql
        .trim_start()
        .trim_end_matches(|character: char| character == ';' || character.is_whitespace());
    format!("({body}\n)")
}
