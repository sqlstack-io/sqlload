//! Discover a Snowflake source's tables: catalog tables matching `include`, and query tables described without reading rows.

use futures_util::{StreamExt, TryStreamExt};
use globset::GlobSet;

use crate::postgres_source::models::SourceTable;
use crate::snowflake_source::_helpers::catalog::{
    catalog_statement, catalog_tables, describe_statement, described_table, folded_table,
    folds_quoted, listed_tables, query_source_table, query_table_statements, show_statement,
    table_matcher,
};
use crate::snowflake_source::constants::{
    DESCRIBED_TABLES_MAX, FOLDS_QUOTED_STATEMENT, PARALLEL_DESCRIBES, SHOWN_OBJECTS,
};
use crate::snowflake_source::errors::SnowflakeSourceError;
use crate::snowflake_source::models::SnowflakeReader;
use crate::sql_api::main::execute_script_rows::execute_script_rows;
use crate::sql_api::main::execute_sql::execute_sql;

/// Every table and view of the connection's database whose `SCHEMA.TABLE` matches `include` and not `exclude` (ignoring case), then one table per query in `queries` (name and SQL), its columns as Snowflake describes the query's result; each column a session that folds quoted identifiers (however the parameter was set) can't read fails to (see [`folded_table`]).
pub async fn read_catalog(
    reader: &SnowflakeReader,
    (include, exclude): (&[String], &[String]),
    queries: &[(String, String)],
) -> Result<Vec<SourceTable>, SnowflakeSourceError> {
    let catalog = async {
        match include.is_empty() {
            true => Ok(Vec::new()),
            false => {
                matching_tables(reader, &table_matcher(include)?, &table_matcher(exclude)?).await
            }
        }
    };
    let described = futures_util::stream::iter(queries)
        .map(|(name, sql)| query_table(reader, name, sql))
        .buffered(PARALLEL_DESCRIBES)
        .try_collect::<Vec<SourceTable>>();
    let folds = async {
        execute_sql(&reader.sql, FOLDS_QUOTED_STATEMENT)
            .await
            .map(|shown| folds_quoted(&shown))
            .map_err(SnowflakeSourceError::from)
    };
    let (mut tables, described, folds) = tokio::try_join!(catalog, described, folds)?;
    tables.extend(described);
    match folds {
        true => Ok(tables.into_iter().map(folded_table).collect()),
        false => Ok(tables),
    }
}

/// The matching tables, listed with `SHOW` and described a few at a time, which takes no warehouse and is quicker than the catalog views; many matching tables read the catalog views once instead.
async fn matching_tables(
    reader: &SnowflakeReader,
    include: &GlobSet,
    exclude: &GlobSet,
) -> Result<Vec<SourceTable>, SnowflakeSourceError> {
    let (tables, views) = (
        show_statement(SHOWN_OBJECTS[0], None),
        show_statement(SHOWN_OBJECTS[1], None),
    );
    let (shown_tables, shown_views) = tokio::try_join!(
        execute_sql(&reader.sql, &tables),
        execute_sql(&reader.sql, &views)
    )?;
    let listed = match listed_tables(&[shown_tables, shown_views], include, exclude) {
        Some(listed) if listed.len() <= DESCRIBED_TABLES_MAX => listed,
        _ => {
            let rows = execute_sql(&reader.sql, &catalog_statement(None)).await?;
            return Ok(catalog_tables(&rows, include, exclude));
        }
    };
    futures_util::stream::iter(listed)
        .map(|table| async move {
            let described = execute_sql(&reader.sql, &describe_statement(None, &table)).await?;
            described_table(table, &described)
        })
        .buffered(PARALLEL_DESCRIBES)
        .try_collect()
        .await
}

/// Query table `name`: its columns as Snowflake describes the result of `sql`, without reading rows.
async fn query_table(
    reader: &SnowflakeReader,
    name: &str,
    sql: &str,
) -> Result<SourceTable, SnowflakeSourceError> {
    let described = execute_script_rows(&reader.sql, &query_table_statements(sql))
        .await
        .map_err(|error| SnowflakeSourceError::Invalid(format!("query table {name}: {error}")))?;
    Ok(query_source_table(
        name,
        &described.last().cloned().unwrap_or_default(),
    ))
}
