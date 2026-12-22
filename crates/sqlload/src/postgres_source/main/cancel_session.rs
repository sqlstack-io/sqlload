//! Cancel the statement a Postgres session runs.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use tokio_postgres::tls::MakeTlsConnect;

use crate::postgres_source::_helpers::rustls_connect::RustlsConnect;
use crate::postgres_source::_helpers::tcp::{by_tunnel_deadline, open_tunnel};
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::{PostgresAddress, SessionCancel};
use crate::ssh_tunnel::models::TunnelStream;
use sqlload_auth::postgres_tls::main::client_config::client_config;

/// Cancel the statement `session` runs, with Postgres's own cancel request: a new connection to the server the session reached, with `address`'s TLS settings and through its bastion, sends the session's cancel key. The key names that session alone, so the request needs no sign-in, and behind a connection pooler it reaches the session's own statement, never another client's. Nothing once the session closed.
pub(crate) async fn cancel_session<'a>(
    mut address: PostgresAddress<'a>,
    session: &'a SessionCancel,
) -> Result<(), PostgresError> {
    if session.open.strong_count() == 0 {
        return Ok(());
    }
    (address.host, address.port) = (&session.host, session.port);
    address.hostaddr = session.hostaddr.as_deref();
    let config = client_config(&address.tls)
        .or_else(|_| client_config(&Default::default()))
        .map_err(|reason| PostgresError::Tls {
            address: address.shown(),
            reason,
        })?;
    let mut tls = RustlsConnect {
        config,
        encrypted: Arc::new(AtomicBool::new(false)),
        refused: Arc::new(AtomicBool::new(false)),
    };
    let failed = |source| PostgresError::Connect {
        address: address.shown(),
        source,
    };
    match address.ssh {
        None => session.key.cancel_query(tls).await.map_err(failed),
        Some(tunnel) => {
            let (stream, deadline) = open_tunnel(&address, tunnel).await?;
            let handshake =
                MakeTlsConnect::<TunnelStream>::make_tls_connect(&mut tls, address.host).map_err(
                    |error| PostgresError::Tls {
                        address: address.shown(),
                        reason: error.to_string(),
                    },
                )?;
            by_tunnel_deadline(
                &address,
                deadline,
                session.key.cancel_query_raw(stream, handshake),
            )
            .await?
            .map_err(failed)
        }
    }
}
