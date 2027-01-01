//! Run SQL statements in order.

use serde_json::Value;

use crate::adapters::bigquery::_helpers::session::link::run_statement;
use crate::adapters::bigquery::_helpers::session::relayout::relayout_rename;
use crate::adapters::bigquery::constants::{RELAYOUT_SUFFIX, TRANSACTION_STATEMENTS};
use crate::adapters::bigquery::models::{BigQueryDestination, BigQueryLink};
use crate::bigquery_api::constants::SET_IAM_POLICY;
use crate::bigquery_api::main::catalog::table_iam_policy::table_iam_policy;
use crate::bigquery_api::models::TableIamCall;
use sqlload_auth::http::errors::ApiError;

/// Run `statements` one after another, each its own query job committing on its own; a transaction statement is refused, since separate jobs cannot hold one open. A relayout's rename (see `render_swap`) keeps the table's IAM policy: it is read before the rename, with a check that the connection may set it again, so a failure there changes nothing, and set on the table the next statement creates under the old name, before the renamed one is dropped, so a failure to set it leaves the rows under the kept name.
pub(in crate::adapters) async fn run_statements(
    destination: &BigQueryDestination,
    statements: &[String],
) -> Result<(), ApiError> {
    if let Some(statement) = statements.iter().find(|statement| {
        TRANSACTION_STATEMENTS.contains(&statement.trim().to_ascii_uppercase().as_str())
    }) {
        return Err(ApiError::Protocol(format!(
            "{statement} was sent to BigQuery, which runs every statement as its own job"
        )));
    }
    let mut kept: Option<([String; 3], Value)> = None;
    for statement in statements {
        let renamed = relayout_rename(statement, &destination.project);
        if let (BigQueryLink::Api(api), Some(table)) = (&destination.link, renamed) {
            let [project, dataset, name] = &table;
            let policy = table_iam_policy(api, (project, dataset, name), TableIamCall::Get).await?;
            let grants = policy["bindings"]
                .as_array()
                .is_some_and(|bindings| !bindings.is_empty());
            if grants
                && table_iam_policy(api, (project, dataset, name), TableIamCall::MaySet).await?
                    != Value::Bool(true)
            {
                return Err(ApiError::Protocol(format!(
                    "{dataset}.{name} has IAM bindings, which recreating it to lay it out anew would drop, and this connection lacks {SET_IAM_POLICY} to set them on the new table; grant it (BigQuery Data Owner has it), or load without --reload; nothing was changed"
                )));
            }
            kept = grants.then_some((table, policy));
        }
        run_statement(destination, statement).await?;
        if !statement.starts_with("CREATE TABLE ") {
            continue;
        }
        if let (BigQueryLink::Api(api), Some(([project, dataset, name], policy))) =
            (&destination.link, kept.take())
        {
            table_iam_policy(api, (&project, &dataset, &name), TableIamCall::Set(&policy))
                .await
                .map_err(|error| {
                    ApiError::Protocol(format!(
                        "{dataset}.{name} was laid out anew, but its IAM bindings could not be set on it: {error}; {dataset}.{name}{RELAYOUT_SUFFIX} still holds its rows and bindings, so set them again or rename it back before the next load"
                    ))
                })?;
        }
    }
    Ok(())
}
