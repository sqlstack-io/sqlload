//! Let a cancel stop the statement a Postgres source's client runs.

use tokio_postgres::Client;

use crate::adapters::postgres::constants::SIGNED_IN_ROLE_SQL;
use crate::load_cancel::main::interrupt_on_cancel::interrupt_on_cancel;
use crate::load_cancel::main::load_cancellable::load_cancellable;
use crate::postgres_source::main::connect_postgres::connect_postgres;
use crate::project::main::postgres_address::postgres_address;
use crate::project::models::ProjectConfig;

/// The client's backend, the server's time once the session is open, and when the server started. Any role reads all three: a connection's `role` may hide the session's own `pg_stat_activity` row.
const BACKEND_SQL: &str = "SELECT pg_backend_pid(), CAST(statement_timestamp() AS text), CAST(pg_postmaster_start_time() AS text)";
/// Cancel the statement a backend runs, only on the server that started then, and only while the backend still serves a session that started by then, so neither another server behind the same address nor a session that reuses the backend's number later is cancelled.
const CANCEL_SESSION_SQL: &str = "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid = $1 AND backend_start <= CAST(CAST($2 AS text) AS timestamptz) AND pg_postmaster_start_time() = CAST(CAST($3 AS text) AS timestamptz)";

/// Have a cancel of the running load stop the statement `client`, a session on `connection`, runs: on cancel, a new session on the connection, acting as the signed-in user (a connection's `role` may not cancel it), cancels it while that backend still serves a session started by then, so one that reuses its number later is never cancelled. Nothing outside a load that can be cancelled; a backend it can't read leaves the statement to finish on a cancel, with a warning.
pub(crate) async fn interrupt_source_on_cancel(
    project: &ProjectConfig,
    connection: &str,
    client: &Client,
) {
    if !load_cancellable() {
        return;
    }
    let (backend, opened, server): (i32, String, String) = match client
        .query_one(BACKEND_SQL, &[])
        .await
    {
        Ok(row) => (row.get(0), row.get(1), row.get(2)),
        Err(error) => {
            tracing::warn!(%error, "the Postgres source's backend can't be read, so a cancel lets its running statement finish");
            return;
        }
    };
    let (project, connection) = (project.clone(), connection.to_owned());
    let runtime = tokio::runtime::Handle::current();
    interrupt_on_cancel(move || {
        runtime.spawn(async move {
            let cancelled = async {
                let address = postgres_address(&project, &connection)?;
                let (client, _) = connect_postgres(address)
                    .await
                    .map_err(|error| error.to_string())?;
                client
                    .batch_execute(SIGNED_IN_ROLE_SQL)
                    .await
                    .map_err(|error| error.to_string())?;
                client
                    .execute(CANCEL_SESSION_SQL, &[&backend, &opened, &server])
                    .await
                    .map_err(|error| error.to_string())
            };
            if let Err(error) = cancelled.await {
                tracing::warn!(%error, "the cancel couldn't stop the statement the Postgres source runs, so it finishes first");
            }
        });
    });
}
