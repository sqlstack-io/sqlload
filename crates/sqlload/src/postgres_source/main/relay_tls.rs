//! TLS for a client that speaks only plain text: the replication client.

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsConnector;

use crate::postgres_source::_helpers::tcp::{by_tunnel_deadline, open_tcp, open_tunnel};
use crate::postgres_source::constants::SSL_REQUEST;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::PostgresAddress;
use crate::session_relay::main::relay_session::relay_session;
use crate::session_relay::models::RelayEndpoint;
use sqlload_auth::postgres_tls::main::client_config::client_config;
use sqlload_auth::postgres_tls::models::SslMode;

/// When `address` may use TLS or goes through a bastion: where the replication client connects (a private socket folder whose `.s.PGSQL.<port>` socket, or on Windows a loopback port, carries the next session opened on it to the server, encrypted, or in plain text when the server refuses TLS under `prefer` (one connection either way, so the server logs no abandoned one), and the application name it must send. `None` to connect directly: `sslmode = "disable"` with no TCP setting to apply, a Unix socket host, or a failed handshake under `prefer`, which libpq also retries in plain text. Through a bastion it never connects directly: that retry opens a fresh channel.
pub async fn relay_tls(
    address: &PostgresAddress<'_>,
) -> Result<Option<RelayEndpoint>, PostgresError> {
    let failed = |reason: String| PostgresError::Tls {
        address: address.shown(),
        reason,
    };
    let name = address.session.application_name();
    if let Some(tunnel) = address.ssh {
        if address.tls.mode != SslMode::Disable {
            let (server, deadline) = open_tunnel(address, tunnel).await?;
            if let Some(relayed) =
                by_tunnel_deadline(address, deadline, negotiate(server, address)).await??
            {
                return Ok(Some(relayed));
            }
        }
        let (server, _) = open_tunnel(address, tunnel).await?;
        return Ok(Some(
            relay_session(server, address.port, name)
                .await
                .map_err(failed)?,
        ));
    }
    let plain = address.tls.mode == SslMode::Disable;
    if address.socket() || (plain && !address.session.tunes_tcp()) {
        return Ok(None);
    }
    let server = open_tcp(address).await?;
    match plain {
        true => Ok(Some(
            relay_session(server, address.port, name)
                .await
                .map_err(failed)?,
        )),
        false => negotiate(server, address).await,
    }
}

/// Ask `server` for TLS and relay the session it allows; `None` when the handshake failed under `prefer`.
async fn negotiate<S>(
    mut server: S,
    address: &PostgresAddress<'_>,
) -> Result<Option<RelayEndpoint>, PostgresError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let failed = |reason: String| PostgresError::Tls {
        address: address.shown(),
        reason,
    };
    let config = match (client_config(&address.tls), address.tls.mode) {
        (Ok(config), _) => config,
        (Err(_), SslMode::Prefer) => return Ok(None),
        (Err(reason), _) => return Err(failed(reason)),
    };
    server
        .write_all(&SSL_REQUEST)
        .await
        .map_err(|error| failed(error.to_string()))?;
    if server
        .read_u8()
        .await
        .map_err(|error| failed(error.to_string()))?
        != b'S'
    {
        return match address.tls.mode {
            SslMode::Prefer => Ok(Some(
                relay_session(server, address.port, address.session.application_name())
                    .await
                    .map_err(failed)?,
            )),
            _ => Err(failed("the server does not offer TLS".to_owned())),
        };
    }
    let name = rustls::pki_types::ServerName::try_from(address.server_name().to_owned())
        .map_err(|error| failed(error.to_string()))?;
    let session = match TlsConnector::from(config).connect(name, server).await {
        Ok(session) => session,
        Err(_) if address.tls.mode == SslMode::Prefer => return Ok(None),
        Err(error) => return Err(failed(format!("TLS handshake failed: {error}"))),
    };
    Ok(Some(
        relay_session(session, address.port, address.session.application_name())
            .await
            .map_err(failed)?,
    ))
}
