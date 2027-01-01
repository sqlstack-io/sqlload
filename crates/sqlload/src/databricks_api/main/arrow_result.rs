//! Read a finished Arrow statement's result.

use serde_json::Value;

use crate::databricks_api::_helpers::statements::result_links;
use crate::databricks_api::models::ArrowResult;
use sqlload_auth::http::errors::ApiError;

/// The columns, chunk count and first download links of `response`, a finished statement run with `EXTERNAL_LINKS` and `ARROW_STREAM`. A result cut short by the warehouse's byte limit is an error, never fewer rows.
pub fn arrow_result(response: &Value) -> Result<ArrowResult, ApiError> {
    let manifest = &response["manifest"];
    if manifest["truncated"].as_bool() == Some(true) {
        return Err(ApiError::Protocol(
            "Databricks cut the result short at its byte limit".to_owned(),
        ));
    }
    let mut columns: Vec<(String, String)> = Vec::new();
    for column in manifest["schema"]["columns"]
        .as_array()
        .into_iter()
        .flatten()
    {
        columns.push((
            column["name"].as_str().unwrap_or_default().to_owned(),
            column["type_text"].as_str().unwrap_or_default().to_owned(),
        ));
    }
    Ok(ArrowResult {
        statement_id: response["statement_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        columns,
        chunk_count: manifest["total_chunk_count"].as_u64().unwrap_or_default() as usize,
        links: result_links(&response["result"]),
    })
}
