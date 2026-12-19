//! A `session` source's reads on a caller's BigQuery session: its project, its dry runs, its catalog's queries, and the query each read sends.

use serde_json::{Value, json};

use crate::adapters::dispatch::main::session::source_bigquery_job::source_bigquery_job;
use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::_helpers::query::{quote_identifier, select_query};
use crate::bigquery_source::constants::GLOB_CHARACTERS;
use crate::bigquery_source::models::BigQueryReadRequest;
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::{ReadColumn, SourceTable};

/// The project a caller's BigQuery `session` reads tables in: the connection's database, else the session's current project (`SELECT @@project_id`), as a caller's BigQuery destination finds it.
pub(crate) async fn session_project(session: &SessionDestination) -> Result<String, LoaderError> {
    if let Some(project) = &session.database {
        return Ok(project.clone());
    }
    first_text(session, "SELECT @@project_id".to_owned())
        .await?
        .ok_or_else(|| {
            LoaderError::Invalid("the caller's BigQuery session names no project".to_owned())
        })
}

/// The first value of the first row `query` returns on `session`, as text.
pub(crate) async fn first_text(
    session: &SessionDestination,
    query: String,
) -> Result<Option<String>, LoaderError> {
    let answers = source_text_rows(session, vec![query])
        .await
        .map_err(|(_, error)| *error)?;
    Ok(answers
        .first()
        .and_then(|rows| rows.first())
        .and_then(|row| row.first().cloned().flatten()))
}

/// The final resource of a dry run of `query` on `session`, which reads and bills nothing: its `statistics.query.schema.fields` are the result's columns, its `jobReference.location` where the session's queries run. A query BigQuery refuses fails with its reason.
pub(crate) async fn dry_run(
    session: &SessionDestination,
    query: &str,
) -> Result<Value, LoaderError> {
    let job = json!({
        "configuration": {"dryRun": true, "query": {"query": query, "useLegacySql": false}},
    });
    let resource = source_bigquery_job(session, job).await?;
    let error = &resource["status"]["errorResult"];
    match error.is_null() {
        true => Ok(resource),
        false => Err(LoaderError::Invalid(format!(
            "BigQuery: {}: {}",
            error["reason"].as_str().unwrap_or_default(),
            error["message"].as_str().unwrap_or_default()
        ))),
    }
}

/// The schema fields a dry run's final `resource` gives its query's result.
pub(crate) fn dry_run_fields(resource: &Value) -> Vec<Value> {
    resource["statistics"]["query"]["schema"]["fields"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// The datasets `patterns` name when none is a glob, sorted; `None` when one is, so the project's datasets must be listed.
pub(crate) fn named_datasets(patterns: &[String]) -> Option<Vec<String>> {
    let mut named: Vec<String> = patterns
        .iter()
        .map(|pattern| (!pattern.contains(GLOB_CHARACTERS)).then(|| pattern.clone()))
        .collect::<Option<_>>()?;
    named.sort();
    named.dedup();
    Some(named)
}

/// The query listing `project`'s datasets in `location`, from its region's `INFORMATION_SCHEMA.SCHEMATA`.
pub(crate) fn datasets_query(project: &str, location: &str) -> String {
    format!(
        "SELECT schema_name FROM {}.{}.INFORMATION_SCHEMA.SCHEMATA ORDER BY schema_name",
        quote_identifier(project),
        quote_identifier(&format!("region-{}", location.to_ascii_lowercase()))
    )
}

/// The query listing dataset `dataset`'s tables and views, from its own `INFORMATION_SCHEMA.TABLES`.
pub(crate) fn tables_query(project: &str, dataset: &str) -> String {
    format!(
        "SELECT table_name FROM {}.{}.INFORMATION_SCHEMA.TABLES ORDER BY table_name",
        quote_identifier(project),
        quote_identifier(dataset)
    )
}

/// The query a caller's session reads `request` with through its client: `select_query`'s, a table read with the filter rather than as of an instant, as a query job reads it, with the columns that a client's Arrow could give another way than the Storage Read API selected as that API gives them: a `JSON` column as its JSON text (`TO_JSON_STRING`), a `GEOGRAPHY` as its WKT text (`ST_ASTEXT`) and an `INTERVAL`, which loads only pinned, as its canonical text (`CAST(... AS STRING)`), each under its own name. `NUMERIC`, `BIGNUMERIC`, timestamps and records arrive as the Storage Read API sends them (decimal128(38, 9), decimal256(76, 38), microseconds, nested Arrow), which the source's conversion casts exactly.
pub(crate) fn session_select_query(project: &str, request: &BigQueryReadRequest<'_>) -> String {
    let mut columns: Vec<ReadColumn> = Vec::with_capacity(request.columns.len());
    for column in request.columns {
        let selected = match held_type(request.table, &column.name) {
            Some("JSON") => format!("TO_JSON_STRING({0}) AS {0}", column.expression),
            Some("GEOGRAPHY") => format!("ST_ASTEXT({0}) AS {0}", column.expression),
            Some("INTERVAL") => format!("CAST({0} AS STRING) AS {0}", column.expression),
            _ => column.expression.clone(),
        };
        columns.push(ReadColumn {
            expression: selected,
            ..column.clone()
        });
    }
    select_query(
        project,
        &BigQueryReadRequest {
            columns: &columns,
            ..*request
        },
        None,
    )
}

/// The BigQuery type `table` holds its column `name` in, as `tables.get` or a dry run describes it.
fn held_type<'a>(table: &'a SourceTable, name: &str) -> Option<&'a str> {
    for column in &table.columns {
        if column.name == name {
            return Some(column.postgres_type.as_str());
        }
    }
    None
}
