//! Run SQL statements in order.

#[cfg(feature = "duckdb")]
use crate::adapters::duckdb::_helpers::blocking::with_connection;
use crate::adapters::duckdb::_helpers::caller::caller_error;
use crate::adapters::duckdb::errors::DuckDbError;
use crate::adapters::duckdb::models::{DuckDbConnection, DuckDbDestination};
use crate::adapters::motherduck_bridge::main::run_statement::run_statement;
use crate::adapters::session::main::_run_statements::run_statements;

/// Run each statement in order, stopping at the first failure (an open transaction is rolled back).
pub(in crate::adapters) async fn execute_statements(
    destination: &DuckDbDestination,
    statements: Vec<String>,
) -> Result<(), DuckDbError> {
    match &destination.connection {
        DuckDbConnection::Caller(session) => run_statements(session, statements)
            .await
            .map_err(caller_error),
        DuckDbConnection::Bridge(bridge) => {
            for statement in statements {
                if let Err(error) = run_statement(bridge, statement, Vec::new()).await {
                    let _ = run_statement(bridge, "ROLLBACK".to_owned(), Vec::new()).await;
                    return Err(error.into());
                }
            }
            Ok(())
        }
        #[cfg(feature = "duckdb")]
        DuckDbConnection::Local(_) => {
            with_connection(destination, move |connection| {
                for statement in &statements {
                    if let Err(error) = connection.execute_batch(statement) {
                        let _ = connection.execute_batch("ROLLBACK");
                        return Err(error.into());
                    }
                }
                Ok(())
            })
            .await
        }
    }
}
