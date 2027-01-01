//! Describe a query's result columns without running it.

use serde_json::{Value, json};

use crate::bigquery_api::main::jobs::dry_run_job::dry_run_job;
use crate::bigquery_api::models::BigQueryClient;
use sqlload_auth::http::errors::ApiError;

/// The schema fields (`name`, `type`, `mode` and sizes, as `tables.get` gives them) of `statement`'s result, from a dry run: nothing is read or billed. `definitions` are the query's temporary external tables (`tableDefinitions`), whose files' schemas the dry run reads, failing where BigQuery can't.
pub async fn query_schema(
    client: &BigQueryClient,
    statement: &str,
    definitions: Option<&Value>,
) -> Result<Vec<Value>, ApiError> {
    let mut query = json!({ "query": statement, "useLegacySql": false });
    if let Some(definitions) = definitions {
        query["tableDefinitions"] = definitions.clone();
    }
    let response = dry_run_job(client, &query).await?;
    Ok(response["statistics"]["query"]["schema"]["fields"]
        .as_array()
        .cloned()
        .unwrap_or_default())
}
