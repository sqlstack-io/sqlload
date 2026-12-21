//! Let a cancel stop the statement a Postgres source's client runs.

use sqlload_auth::postgres_tls::models::Encryption;
use tokio_postgres::Client;

use crate::load_cancel::main::interrupt_on_cancel::interrupt_on_cancel;
use crate::load_cancel::main::load_cancellable::load_cancellable;
use crate::postgres_source::constants::{BACKEND_SQL, CANCEL_SESSION_SQL, SIGNED_IN_ROLE_SQL};
use crate::postgres_source::main::connect_postgres::connect_postgres;
use crate::project::main::postgres_address::postgres_address;
use crate::project::models::ProjectConfig;

/// `client`, a session on `connection`, as it was connected, a cancel of the running load now stopping the statement it runs: on cancel, a new session on the connection, acting as the signed-in user (a connection's `role` may not cancel it), cancels it while that backend still serves a session started by then, so one that reuses its number later is never cancelled. Nothing outside a load that can be cancelled; a backend it can't read leaves the statement to finish on a cancel, with a warning.
pub(crate) async fn interrupt_source_on_cancel(
    project: &ProjectConfig,
    connection: &str,
    (client, encryption): (Client, Encryption),
) -> (Client, Encryption) {
    if !load_cancellable() {
        return (client, encryption);
    }
    let (backend, opened, server): (i32, String, String) = match client
        .query_one(BACKEND_SQL, &[])
        .await
    {
        Ok(row) => (row.get(0), row.get(1), row.get(2)),
        Err(error) => {
            tracing::warn!(%error, "the Postgres source's backend can't be read, so a cancel lets its running statement finish");
            return (client, encryption);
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
    (client, encryption)
}
