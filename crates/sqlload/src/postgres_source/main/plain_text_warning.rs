//! The warning for a Postgres source read over the network in plain text.

use crate::loader::constants::LOCALHOST;
use crate::postgres_source::models::PostgresAddress;
use sqlload_auth::postgres_tls::models::{Encryption, SslMode};

/// A warning when source `source_name` reads `address` over the network in plain text because the server refused TLS under `sslmode = "prefer"`; none for a loopback or Unix socket host, whose traffic stays on the machine, or for an explicit `disable`.
pub fn plain_text_warning(
    (source_name, connection): (&str, &str),
    address: &PostgresAddress<'_>,
    encryption: Encryption,
) -> Option<String> {
    let reached = address.hostaddr.unwrap_or(address.host);
    let local = reached == LOCALHOST
        || address.socket()
        || reached
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    (encryption == Encryption::None && address.tls.mode == SslMode::Prefer && !local).then(|| {
        format!(
            "[sources.{source_name}] reads {}:{} in plain text: the server does not offer TLS, so sslmode = \"prefer\" fell back; set sslmode = \"require\" (or \"verify-full\") on connection {connection} to refuse plain text, or \"disable\" to accept it",
            address.server_name(), address.port
        )
    })
}
