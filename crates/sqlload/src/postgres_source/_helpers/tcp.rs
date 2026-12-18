//! The TCP connection SQLLoad opens to Postgres itself, for the replication client, carrying libpq's connection settings.

use std::future::Future;
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;

use crate::postgres_source::constants::POSTGRES_TUNNEL_STAGE;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::PostgresAddress;
use crate::ssh_tunnel::main::open_channel::open_channel;
use crate::ssh_tunnel::main::open_session::open_session;
use crate::ssh_tunnel::models::{SshTunnel, TunnelStream};

/// `opening`'s result, or a refusal naming `connect_timeout` once it takes longer than the connection allows.
pub(crate) async fn within_connect_timeout<T>(
    address: &PostgresAddress<'_>,
    opening: impl Future<Output = T>,
) -> Result<T, PostgresError> {
    let Some(limit) = address.session.connect_timeout() else {
        return Ok(opening.await);
    };
    tokio::time::timeout(limit, opening)
        .await
        .map_err(|_| PostgresError::Open {
            address: address.shown(),
            reason: format!(
                "no connection within {} s (connect_timeout)",
                limit.as_secs()
            ),
        })
}

/// A channel through `tunnel` to `address`, and the deadline the Postgres session opened over it must meet. With `connect_timeout` set, one deadline covers reaching the bastion, signing in, opening the channel and the Postgres session over it. Unset, SSH's own limits govern the bastion's session, after which the 30-second default covers opening the channel and the Postgres session over it, so a dead server behind a working tunnel can't hang the run. A timeout names its stage.
pub(crate) async fn open_tunnel(
    address: &PostgresAddress<'_>,
    tunnel: &SshTunnel,
) -> Result<(TunnelStream, Option<tokio::time::Instant>), PostgresError> {
    let limit = address.session.connect_timeout();
    let explicit = address.session.connect_timeout.is_some();
    let session_deadline = limit
        .filter(|_| explicit)
        .and_then(|limit| tokio::time::Instant::now().checked_add(limit));
    open_session(tunnel, session_deadline).await?;
    let deadline = session_deadline.or_else(|| {
        limit
            .filter(|_| !explicit)
            .and_then(|limit| tokio::time::Instant::now().checked_add(limit))
    });
    let stream = by_tunnel_deadline(
        address,
        deadline,
        open_channel(tunnel, address.host, address.port),
    )
    .await??;
    Ok((stream, deadline))
}

/// `opening`'s result, or a refusal naming the tunnel stage and `connect_timeout` once `deadline` passes; no limit without one.
pub(crate) async fn by_tunnel_deadline<T>(
    address: &PostgresAddress<'_>,
    deadline: Option<tokio::time::Instant>,
    opening: impl Future<Output = T>,
) -> Result<T, PostgresError> {
    let Some(deadline) = deadline else {
        return Ok(opening.await);
    };
    tokio::time::timeout_at(deadline, opening)
        .await
        .map_err(|_| PostgresError::Open {
            address: address.shown(),
            reason: format!(
                "{POSTGRES_TUNNEL_STAGE}: no connection within {} s (connect_timeout)",
                address
                    .session
                    .connect_timeout()
                    .map_or(0, |limit| limit.as_secs())
            ),
        })
}

/// A TCP connection to `address`, with its keepalive and user-timeout settings applied as libpq applies them.
pub(crate) async fn open_tcp(address: &PostgresAddress<'_>) -> Result<TcpStream, PostgresError> {
    let failed = |error: std::io::Error| PostgresError::Open {
        address: address.shown(),
        reason: error.to_string(),
    };
    let stream = within_connect_timeout(
        address,
        TcpStream::connect((address.hostaddr.unwrap_or(address.host), address.port)),
    )
    .await?
    .map_err(failed)?;
    stream.set_nodelay(true).map_err(failed)?;
    let session = &address.session;
    let socket = SockRef::from(&stream);
    let keepalives = session.keepalives != Some(0);
    socket.set_keepalive(keepalives).map_err(failed)?;
    let mut tuned = TcpKeepalive::new();
    let (idle, interval, count) = session.keepalive_tuning();
    if let Some(seconds) = idle {
        tuned = tuned.with_time(Duration::from_secs(seconds));
    }
    if let Some(seconds) = interval {
        tuned = tuned.with_interval(Duration::from_secs(seconds));
    }
    if let Some(count) = count {
        tuned = tuned.with_retries(count);
    }
    let tunes_keepalives = idle.is_some() || interval.is_some() || count.is_some();
    if keepalives && tunes_keepalives {
        socket.set_tcp_keepalive(&tuned).map_err(failed)?;
    }
    #[cfg(target_os = "linux")]
    if let Some(millis) = session.tcp_user_timeout {
        socket
            .set_tcp_user_timeout(Some(Duration::from_millis(millis)))
            .map_err(failed)?;
    }
    Ok(stream)
}
