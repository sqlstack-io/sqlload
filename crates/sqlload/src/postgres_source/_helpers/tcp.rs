//! The TCP connection SQLLoad opens to Postgres itself, for the replication client, carrying libpq's connection settings.

use std::future::Future;
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;

use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::PostgresAddress;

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

/// A TCP connection to `address`, with its keepalive and user-timeout settings applied as libpq applies them.
pub(crate) async fn open_tcp(address: &PostgresAddress<'_>) -> Result<TcpStream, PostgresError> {
    let failed = |error: std::io::Error| PostgresError::Open {
        address: address.shown(),
        reason: error.to_string(),
    };
    let stream = within_connect_timeout(address, TcpStream::connect((address.host, address.port)))
        .await?
        .map_err(failed)?;
    stream.set_nodelay(true).map_err(failed)?;
    let session = &address.session;
    let socket = SockRef::from(&stream);
    let keepalives = session.keepalives != Some(0);
    socket.set_keepalive(keepalives).map_err(failed)?;
    let mut tuned = TcpKeepalive::new();
    if let Some(seconds) = session.keepalives_idle {
        tuned = tuned.with_time(Duration::from_secs(seconds));
    }
    if let Some(seconds) = session.keepalives_interval {
        tuned = tuned.with_interval(Duration::from_secs(seconds));
    }
    if let Some(count) = session.keepalives_count {
        tuned = tuned.with_retries(count);
    }
    let tunes_keepalives = session.keepalives_idle.is_some()
        || session.keepalives_interval.is_some()
        || session.keepalives_count.is_some();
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
