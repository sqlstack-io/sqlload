//! Read, test and set a table's IAM policy, which a table recreated under the same name doesn't inherit.

use serde_json::{Value, json};

use crate::bigquery_api::_helpers::requests::json_with_retries;
use crate::bigquery_api::constants::SET_IAM_POLICY;
use crate::bigquery_api::models::{BigQueryClient, TableIamCall};
use sqlload_auth::http::errors::ApiError;

/// `call` on `project.dataset.table`'s IAM policy. `Get` (`tables.getIamPolicy`) answers the policy at version 3, its bindings absent when it has none. `MaySet` (`tables.testIamPermissions`) answers whether the client holds [`SET_IAM_POLICY`] on it. `Set` (`tables.setIamPolicy`) gives it a policy read from another table, its `etag`, which names that table's policy, left out, and answers `null`.
pub async fn table_iam_policy(
    client: &BigQueryClient,
    (project, dataset, table): (&str, &str, &str),
    call: TableIamCall<'_>,
) -> Result<Value, ApiError> {
    let table_url = format!(
        "{}/projects/{project}/datasets/{dataset}/tables/{table}",
        client.base_url
    );
    let (method, body) = match call {
        TableIamCall::Get => (
            "getIamPolicy",
            json!({"options": {"requestedPolicyVersion": 3}}),
        ),
        TableIamCall::MaySet => (
            "testIamPermissions",
            json!({"permissions": [SET_IAM_POLICY]}),
        ),
        TableIamCall::Set(policy) => {
            let mut policy = policy.clone();
            if let Some(fields) = policy.as_object_mut() {
                fields.remove("etag");
            }
            ("setIamPolicy", json!({"policy": policy}))
        }
    };
    let url = format!("{table_url}:{method}");
    let answer = json_with_retries(client, |http| http.post(&url).json(&body)).await?;
    Ok(match call {
        TableIamCall::Get => answer,
        TableIamCall::MaySet => {
            Value::Bool(answer["permissions"].as_array().is_some_and(|granted| {
                granted
                    .iter()
                    .any(|permission| permission == SET_IAM_POLICY)
            }))
        }
        TableIamCall::Set(_) => Value::Null,
    })
}
