//! Connect to Postgres.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio_postgres::config::SslMode as ClientSslMode;
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::{Client, Config};

use crate::postgres_hosts::main::connect_listed::connect_listed;
use crate::postgres_source::_helpers::rustls_connect::RustlsConnect;
use crate::postgres_source::_helpers::server_reason::{attempt_reason, server_reason};
use crate::postgres_source::_helpers::tcp::{
    by_tunnel_deadline, open_tunnel, within_connect_timeout,
};
use crate::postgres_source::constants::SESSION_OPTIONS;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::PostgresAddress;
use crate::project::main::postgres_password::postgres_password;
use crate::ssh_tunnel::models::TunnelStream;
use sqlload_auth::postgres_tls::main::certificate_check::certificate_check;
use sqlload_auth::postgres_tls::main::client_config::client_config;
use sqlload_auth::postgres_tls::models::{Encryption, SslMode};

/// An open client, and what protects it; the connection runs on its own task until the client is dropped. As in libpq, `allow` connects in TLS only when the server refuses plain text, `prefer` connects in plain text when the server refuses TLS or the handshake fails, a Unix socket never uses TLS, and certificate files TLS can't use stop only a connection that must encrypt. Through a bastion, TLS still runs end to end with the database and `verify-full` checks the database's own host name. A connection listing several servers, or asking for a kind of server, reaches the one its load's first session picked, so a load never spreads over several.
pub async fn connect_postgres(
    address: PostgresAddress<'_>,
) -> Result<(Client, Encryption), PostgresError> {
    if address.picks() {
        return Box::pin(connect_listed(&address)).await;
    }
    let address = &address;
    let socket = address.socket();
    let tls_failed = |reason| PostgresError::Tls {
        address: address.shown(),
        reason,
    };
    let (config, unusable) = match (client_config(&address.tls), address.tls.mode) {
        (Ok(config), _) => (config, None),
        (Err(_), SslMode::Disable) => (
            client_config(&Default::default()).map_err(tls_failed)?,
            None,
        ),
        (Err(_), _) if socket => (
            client_config(&Default::default()).map_err(tls_failed)?,
            None,
        ),
        (Err(reason), SslMode::Prefer | SslMode::Allow) => (
            client_config(&Default::default()).map_err(tls_failed)?,
            Some(tls_failed(reason)),
        ),
        (Err(reason), _) => return Err(tls_failed(reason)),
    };
    let tls = RustlsConnect {
        config,
        encrypted: Arc::new(AtomicBool::new(false)),
        refused: Arc::new(AtomicBool::new(false)),
    };
    let mode = match (address.tls.mode, socket, unusable.is_some()) {
        (SslMode::Disable | SslMode::Allow, _, _) | (_, true, _) | (SslMode::Prefer, _, true) => {
            ClientSslMode::Disable
        }
        (SslMode::Prefer, false, false) => ClientSslMode::Prefer,
        (SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull, false, _) => {
            ClientSslMode::Require
        }
    };
    let connected = attempt(address, mode, tls.clone()).await;
    let client = match (address.tls.mode, connected) {
        (SslMode::Prefer, Err(_))
            if mode == ClientSslMode::Prefer && tls.refused.load(Ordering::Relaxed) =>
        {
            attempt(address, ClientSslMode::Disable, tls.clone()).await
        }
        (
            SslMode::Allow,
            Err(PostgresError::Connect {
                address: shown,
                source,
            }),
        ) if !socket && source.as_db_error().is_some() => {
            let retried = match unusable {
                Some(error) => Err(error),
                None => attempt(address, ClientSslMode::Require, tls.clone()).await,
            };
            retried.map_err(|second| PostgresError::NoServer {
                address: address.shown(),
                reason: format!(
                    "in plain text, {}; in TLS, {}",
                    server_reason(&source),
                    attempt_reason(&second)
                ),
                failures: vec![
                    PostgresError::Connect {
                        address: shown,
                        source,
                    },
                    second,
                ],
                mismatched: false,
            })
        }
        (_, connected) => connected,
    }?;
    let encryption = match tls.encrypted.load(Ordering::Relaxed) {
        true => certificate_check(&address.tls),
        false => Encryption::None,
    };
    Ok((client, encryption))
}

/// One try at a client for `address` with TLS mode `mode`, directly or through its bastion; its connection runs on its own task, which logs how it ended if it failed.
async fn attempt(
    address: &PostgresAddress<'_>,
    mode: ClientSslMode,
    mut tls: RustlsConnect,
) -> Result<Client, PostgresError> {
    let mut settings = client_settings(address, mode);
    if let Some(password) = postgres_password(address) {
        settings.password(password);
    }
    let failed = |source| PostgresError::Connect {
        address: address.shown(),
        source,
    };
    type Connection = Pin<Box<dyn Future<Output = Result<(), tokio_postgres::Error>> + Send>>;
    let (client, connection): (Client, Connection) = match address.ssh {
        None => {
            let (client, connection) = within_connect_timeout(address, settings.connect(tls))
                .await?
                .map_err(failed)?;
            (client, Box::pin(connection))
        }
        Some(tunnel) => {
            let (stream, deadline) = open_tunnel(address, tunnel).await?;
            let handshake =
                MakeTlsConnect::<TunnelStream>::make_tls_connect(&mut tls, address.host).map_err(
                    |error| PostgresError::Tls {
                        address: address.shown(),
                        reason: error.to_string(),
                    },
                )?;
            let (client, connection) =
                by_tunnel_deadline(address, deadline, settings.connect_raw(stream, handshake))
                    .await?
                    .map_err(failed)?;
            (client, Box::pin(connection))
        }
    };
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            tracing::warn!(
                reason = %server_reason(&error),
                "Postgres connection closed with an error"
            );
        }
    });
    Ok(client)
}

/// The client's settings for `address`, with TLS mode `mode`.
fn client_settings(address: &PostgresAddress<'_>, mode: ClientSslMode) -> Config {
    let session = &address.session;
    let mut config = address.addressed_config();
    config
        .port(address.port)
        .user(address.user)
        .dbname(address.database)
        .application_name(session.application_name())
        .options(session.options_before(SESSION_OPTIONS))
        .ssl_mode(mode)
        .keepalives(session.keepalives != Some(0));
    if let Some(limit) = session.connect_timeout() {
        config.connect_timeout(limit);
    }
    let (idle, interval, count) = session.keepalive_tuning();
    if let Some(seconds) = idle {
        config.keepalives_idle(Duration::from_secs(seconds));
    }
    if let Some(seconds) = interval {
        config.keepalives_interval(Duration::from_secs(seconds));
    }
    if let Some(count) = count {
        config.keepalives_retries(count);
    }
    if let Some(millis) = session.tcp_user_timeout {
        config.tcp_user_timeout(Duration::from_millis(millis));
    }
    config
}
