//! A Postgres target's sessions.

use tokio_postgres::Client;

use crate::adapters::postgres::models::PostgresOwn;
use crate::load_cancel::main::interrupt_on_cancel::interrupt_on_cancel;
use crate::load_cancel::main::load_cancellable::load_cancellable;
use crate::loader::errors::LoaderError;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::main::cancel_session::cancel_session;
use crate::postgres_source::main::open_postgres::open_postgres;
use crate::postgres_source::models::{PostgresAddress, SessionCancel};
use crate::project::main::postgres_address::postgres_address;
use sqlload_auth::postgres_tls::models::Encryption;

/// The address and TLS settings a Postgres source on the target's connection uses, with the target's database instead of the connection's when it names one.
fn target_address(destination: &PostgresOwn) -> Result<PostgresAddress<'_>, String> {
    let mut address = postgres_address(&destination.project, &destination.connection)?;
    if let Some(database) = &destination.database {
        address.database = database;
    }
    Ok(address)
}

/// The target's session and what protects it, opened on first use. The shared session opens again when it closed; a table's own session does not, since its temporary staging table and open transaction went with it, so its load fails instead.
pub(crate) async fn session(
    destination: &PostgresOwn,
) -> Result<tokio::sync::OwnedMutexGuard<Option<(Client, Encryption)>>, LoaderError> {
    let mut held = destination.session.clone().lock_owned().await;
    let closed = held.as_ref().map(|(client, _)| client.is_closed());
    match (closed, destination.reconnects) {
        (None, _) | (Some(true), true) => {
            let address = target_address(destination).map_err(LoaderError::Invalid)?;
            let (connected, cancel) = open_postgres(address).await?;
            if !destination.reconnects {
                interrupt_cancelled(destination, cancel);
            }
            *held = Some(connected);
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

/// Have a cancel of the table's load stop the statement `session`, the table's own session, runs, rolling back its open transaction's work (see [`cancel_session`]); a session closed by then is skipped. Nothing outside a load that can be cancelled.
fn interrupt_cancelled(destination: &PostgresOwn, session: SessionCancel) {
    if !load_cancellable() {
        return;
    }
    let destination = PostgresOwn {
        session: Default::default(),
        ..destination.clone()
    };
    let runtime = tokio::runtime::Handle::current();
    interrupt_on_cancel(move || {
        if session.open.strong_count() == 0 {
            return;
        }
        runtime.spawn(async move {
            let cancelled = async {
                let address = target_address(&destination)?;
                cancel_session(address, &session)
                    .await
                    .map_err(|error| error.to_string())
            };
            if let Err(error) = cancelled.await {
                tracing::warn!(%error, "the cancel couldn't stop the statement the table's Postgres session runs, so it finishes first");
            }
        });
    });
}

/// A Postgres error as the loader reports it.
pub(crate) fn query_error(error: tokio_postgres::Error) -> LoaderError {
    LoaderError::Postgres(PostgresError::Query(error))
}
