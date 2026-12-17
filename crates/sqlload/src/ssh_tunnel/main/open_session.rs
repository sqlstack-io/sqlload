//! Open the session with a bastion that tunnels go through.

use crate::ssh_tunnel::_helpers::session::shared_session;
use crate::ssh_tunnel::errors::SshError;
use crate::ssh_tunnel::models::SshTunnel;

/// `tunnel`'s one session with its bastion, opened when it has none or it closed, each stage within SSH's own limit or by `deadline` when that comes first; a failure names its stage. [`open_channel`](crate::ssh_tunnel::main::open_channel::open_channel) then uses it without waiting on the bastion's sign-in.
pub async fn open_session(
    tunnel: &SshTunnel,
    deadline: Option<tokio::time::Instant>,
) -> Result<(), SshError> {
    shared_session(tunnel, deadline)
        .await
        .map(|_| ())
        .map_err(|reason| SshError {
            route: tunnel.route(),
            reason,
        })
}
