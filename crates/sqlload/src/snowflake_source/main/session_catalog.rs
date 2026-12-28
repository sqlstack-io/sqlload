//! Discover a `session` source's tables through the caller's Snowflake session.

use crate::adapters::dispatch::main::session::open_source_session::open_source_session;
use crate::adapters::dispatch::main::session::source_database::source_database;
use crate::adapters::dispatch::main::session::source_named_rows::source_named_rows;
use crate::adapters::session::models::SessionDestination;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::{ProjectConfig, SourceConfig};
use crate::snowflake_source::_helpers::catalog::{
    catalog_statement, catalog_tables, describe_statement, described_table, folded_table,
    folds_quoted, listed_tables, query_source_table, query_table_statements, show_statement,
    table_matcher,
};
use crate::snowflake_source::constants::{
    DESCRIBED_TABLES_MAX, FOLDS_QUOTED_STATEMENT, SHOWN_OBJECTS,
};
use crate::sql_api::models::SqlRows;

/// Every table and view of the connection's `database` (else the session's current database), each named in it, whose `SCHEMA.TABLE` matches `source`'s `include` and not its `exclude` (ignoring case), then one table per query table, its columns as Snowflake describes the query's result without reading rows, as a `snowflake` source finds them, each column a session that folds quoted identifiers can't read failing to (see [`folded_table`]); the queries run one after another on a session of its own on `source`'s connection, which the caller attaches. A failure the session reports keeps its kind, so a transient one stays retryable.
pub async fn session_catalog(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let session = open_source_session(project, &source.connection).await?;
    let mut tables = match source.include.is_empty() {
        true => Vec::new(),
        false => matching_tables(&session, source).await?,
    };
    for (name, table) in &source.tables {
        let Some(sql) = table.sql.as_deref() else {
            continue;
        };
        let mut described = SqlRows::default();
        for statement in query_table_statements(sql) {
            described = source_named_rows(&session, statement, ())
                .await
                .map_err(|error| match error.is_retryable() {
                    true => LoaderError::Transient(format!("query table {name}: {error}")),
                    false => LoaderError::Invalid(format!("query table {name}: {error}")),
                })?;
        }
        tables.push(query_source_table(name, &described));
    }
    let shown = source_named_rows(&session, FOLDS_QUOTED_STATEMENT.to_owned(), ()).await?;
    match folds_quoted(&shown) {
        true => Ok(tables.into_iter().map(folded_table).collect()),
        false => Ok(tables),
    }
}

/// The tables matching `source`'s patterns, listed with `SHOW` and described one by one; many matching tables read the catalog views once instead.
async fn matching_tables(
    session: &SessionDestination,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let (include, exclude) = (
        table_matcher(&source.include)?,
        table_matcher(&source.exclude)?,
    );
    let database = source_database(session);
    let database = database.as_deref();
    let shown = [
        source_named_rows(session, show_statement(SHOWN_OBJECTS[0], database), ()).await?,
        source_named_rows(session, show_statement(SHOWN_OBJECTS[1], database), ()).await?,
    ];
    let listed = match listed_tables(&shown, &include, &exclude) {
        Some(listed) if listed.len() <= DESCRIBED_TABLES_MAX => listed,
        _ => {
            let rows = source_named_rows(session, catalog_statement(database), ()).await?;
            return Ok(catalog_tables(&rows, &include, &exclude));
        }
    };
    let mut tables = Vec::with_capacity(listed.len());
    for table in listed {
        let described =
            source_named_rows(session, describe_statement(database, &table), ()).await?;
        tables.push(described_table(table, &described)?);
    }
    Ok(tables)
}
