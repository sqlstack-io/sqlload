//! Run SQL statements in order.

use crate::adapters::contract::constants::{BEGIN_STATEMENT, COMMIT_STATEMENT};
use crate::adapters::postgres::_helpers::session::{query_error, session};
use crate::adapters::postgres::models::{PostgresDestination, PostgresLink};
use crate::adapters::session::main::_run_statements::run_statements as run_caller;
use crate::loader::errors::LoaderError;

/// Run each statement in order on the target's session (a caller's rolls back the same way), stopping at the first failure; an open transaction is rolled back, so a failed write leaves the table as it was.
pub(in crate::adapters) async fn run_statements(
    destination: &PostgresDestination,
    statements: &[String],
) -> Result<(), LoaderError> {
    if statements.is_empty() {
        return Ok(());
    }
    let own = match &destination.link {
        PostgresLink::Own(own) => own,
        PostgresLink::Caller(caller) => return run_caller(caller, statements.to_vec()).await,
    };
    let held = session(own).await?;
    let Some((client, _)) = held.as_ref() else {
        return Ok(());
    };
    let mut in_transaction = false;
    for statement in statements {
        tracing::debug!(%statement, "running on Postgres");
        in_transaction = match statement.as_str() {
            BEGIN_STATEMENT => true,
            COMMIT_STATEMENT => false,
            _ => in_transaction,
        };
        if let Err(error) = client.batch_execute(statement).await {
            if in_transaction
                && !client.is_closed()
                && let Err(rollback) = client.batch_execute("ROLLBACK").await
            {
                tracing::warn!(error = %rollback, "cannot roll back after a failed statement");
            }
            return Err(query_error(error));
        }
    }
    Ok(())
}
