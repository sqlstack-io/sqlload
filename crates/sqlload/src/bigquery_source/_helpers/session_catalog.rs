//! The tables and views `include` matches on a caller's BigQuery session, found through its queries and `tables.get`.

use globset::GlobSet;

use crate::adapters::contract::models::TableName;
use crate::adapters::dispatch::main::session::source_bigquery_table::source_bigquery_table;
use crate::adapters::dispatch::main::session::source_text_rows::source_text_rows;
use crate::adapters::session::errors::SessionErrorKind;
use crate::adapters::session::models::SessionDestination;
use crate::bigquery_source::_helpers::caller::{
    datasets_query, dry_run, named_datasets, tables_query,
};
use crate::bigquery_source::_helpers::catalog::{dataset_patterns, listed_table, matcher};
use crate::loader::errors::LoaderError;
use crate::postgres_source::models::SourceTable;
use crate::project::models::SourceConfig;

/// The tables and views of `project` matching `source`'s patterns, sorted, each described by `tables.get`; one that no longer exists is skipped, as is a dataset that doesn't.
pub(crate) async fn matching_tables(
    session: &SessionDestination,
    project: &str,
    source: &SourceConfig,
) -> Result<Vec<SourceTable>, LoaderError> {
    let (included, excluded) = (matcher(&source.include)?, matcher(&source.exclude)?);
    let patterns = dataset_patterns(&source.include);
    let datasets = match named_datasets(&patterns) {
        Some(named) => named,
        None => listed_datasets(session, project, &patterns).await?,
    };
    let names = matching_names(session, (project, &datasets), (&included, &excluded)).await?;
    let mut tables: Vec<SourceTable> = Vec::with_capacity(names.len());
    for (dataset, table) in names {
        let named = TableName {
            database: Some(project.to_owned()),
            schema: dataset.clone(),
            table: table.clone(),
        };
        if let Some(found) = source_bigquery_table(session, named).await? {
            tables.push(listed_table((dataset, table), &found, None));
        }
    }
    Ok(tables)
}

/// The `(dataset, table)` names in `datasets` of `project` whose `dataset.table` matches `included` and not `excluded`, sorted, each dataset's from its own `INFORMATION_SCHEMA.TABLES`; a dataset that doesn't exist lists none.
async fn matching_names(
    session: &SessionDestination,
    (project, datasets): (&str, &[String]),
    (included, excluded): (&GlobSet, &GlobSet),
) -> Result<Vec<(String, String)>, LoaderError> {
    let mut names: Vec<(String, String)> = Vec::new();
    for dataset in datasets {
        let listed = match source_text_rows(session, vec![tables_query(project, dataset)]).await {
            Ok(answers) => answers.into_iter().next().unwrap_or_default(),
            Err((_, error)) if not_found(&error) => continue,
            Err((_, error)) => return Err(*error),
        };
        for table in listed
            .into_iter()
            .filter_map(|row| row.into_iter().next().flatten())
        {
            let qualified = format!("{dataset}.{table}");
            if included.is_match(&qualified) && !excluded.is_match(&qualified) {
                names.push((dataset.clone(), table));
            }
        }
    }
    names.sort();
    Ok(names)
}

/// `project`'s datasets matching `patterns`, listed in the location a dry run on the session says its queries run in.
async fn listed_datasets(
    session: &SessionDestination,
    project: &str,
    patterns: &[String],
) -> Result<Vec<String>, LoaderError> {
    let resource = dry_run(session, "SELECT 1").await?;
    let location = resource["jobReference"]["location"]
        .as_str()
        .ok_or_else(|| {
            LoaderError::Invalid(
                "the caller's BigQuery session says no location its queries run in, which listing its datasets for an include pattern with a glob dataset needs; name each dataset in include".to_owned(),
            )
        })?;
    let datasets = matcher(patterns)?;
    let answers = source_text_rows(session, vec![datasets_query(project, location)])
        .await
        .map_err(|(_, error)| *error)?;
    Ok(answers
        .into_iter()
        .flatten()
        .filter_map(|row| row.into_iter().next().flatten())
        .filter(|dataset| datasets.is_match(dataset))
        .collect())
}

/// Whether the session said what `error`'s query named doesn't exist.
fn not_found(error: &LoaderError) -> bool {
    matches!(error, LoaderError::Session(error) if error.kind == SessionErrorKind::NotFound)
}
