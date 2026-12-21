//! A Postgres target's sessions.

use std::sync::Arc;

use tokio_postgres::Client;

use crate::adapters::postgres::constants::{BACKEND_PID_SQL, CANCEL_BACKEND_SQL};
use crate::adapters::postgres::models::PostgresOwn;
use crate::load_cancel::main::interrupt_on_cancel::interrupt_on_cancel;
use crate::load_cancel::main::load_cancellable::load_cancellable;
use crate::loader::errors::LoaderError;
use crate::postgres_source::constants::SIGNED_IN_ROLE_SQL;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::main::connect_postgres::connect_postgres;
use crate::project::main::postgres_address::postgres_address;
use sqlload_auth::postgres_tls::models::Encryption;

/// A new session on the target, with the address and TLS settings a Postgres source on the connection uses (the target's database instead of the connection's when it names one), and what protects it.
async fn connect_session(destination: &PostgresOwn) -> Result<(Client, Encryption), LoaderError> {
    let mut address = postgres_address(&destination.project, &destination.connection)
        .map_err(LoaderError::Invalid)?;
    if let Some(database) = &destination.database {
        address.database = database;
    }
    Ok(connect_postgres(address).await?)
}

/// The target's session and what protects it, opened on first use. The shared session opens again when it closed; a table's own session does not, since its temporary staging table and open transaction went with it, so its load fails instead.
pub(crate) async fn session(
    destination: &PostgresOwn,
) -> Result<tokio::sync::OwnedMutexGuard<Option<(Client, Encryption)>>, LoaderError> {
    let mut held = destination.session.clone().lock_owned().await;
    let closed = held.as_ref().map(|(client, _)| client.is_closed());
    match (closed, destination.reconnects) {
        (None, _) | (Some(true), true) => {
            let (client, encryption) = connect_session(destination).await?;
            if !destination.reconnects && load_cancellable() {
                interrupt_cancelled(destination, &client).await;
            }
            *held = Some((client, encryption));
        }
        (Some(true), false) => {
            return Err(LoaderError::Transient(
                "the table's Postgres session closed, and its staging table with it; nothing it had not committed was written".to_owned(),
            ));
        }
        (Some(false), _) => {}
    }
    Ok(held)
}

/// Have a cancel of the table's load stop the statement `client`, the table's own session, runs: it reads the session's backend, and on cancel, while the session is still open, asks the server on a new session opened as this one was (the same address, TLS and tunnel), as the signed-in user (a connection's `role` may not cancel it), to cancel that backend's statement, rolling back its open transaction's work. The cancel holds the session only weakly, so a dropped session is never kept open for it, and a session the server closed is skipped, since its backend may serve another session by then. A backend it can't read leaves the statement to finish on a cancel, with a warning.
async fn interrupt_cancelled(destination: &PostgresOwn, client: &Client) {
    let backend: i32 = match client.query_one(BACKEND_PID_SQL, &[]).await {
        Ok(row) => row.get(0),
        Err(error) => {
            tracing::warn!(%error, "the table's Postgres backend can't be read, so a cancel lets its running statement finish");
            return;
        }
    };
    let session = Arc::downgrade(&destination.session);
    let destination = PostgresOwn {
        session: Arc::default(),
        ..destination.clone()
    };
    let runtime = tokio::runtime::Handle::current();
    interrupt_on_cancel(move || {
        let Some(open) = session.upgrade() else {
            return;
        };
        runtime.spawn(async move {
            let ended = match open.try_lock() {
                Ok(held) => held.as_ref().is_none_or(|(client, _)| client.is_closed()),
                Err(_) => false,
            };
            if ended {
                return;
            }
            let cancelled = async {
                let (client, _) = connect_session(&destination).await?;
                client
                    .batch_execute(SIGNED_IN_ROLE_SQL)
                    .await
                    .map_err(query_error)?;
                client
                    .execute(CANCEL_BACKEND_SQL, &[&backend])
                    .await
                    .map_err(query_error)
            };
            if let Err(error) = cancelled.await {
                tracing::warn!(%error, "the cancel couldn't stop the statement the table's Postgres session runs, so it finishes first");
            }
            drop(open);
        });
    });
}

/// A Postgres error as the loader reports it.
pub(crate) fn query_error(error: tokio_postgres::Error) -> LoaderError {
    LoaderError::Postgres(PostgresError::Query(error))
}
