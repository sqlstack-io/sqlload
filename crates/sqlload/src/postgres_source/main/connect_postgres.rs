//! Connect to Postgres.

use tokio_postgres::Client;

use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::main::open_postgres::open_postgres;
use crate::postgres_source::models::PostgresAddress;
use sqlload_auth::postgres_tls::models::Encryption;

/// An open client, and what protects it; the connection runs on its own task until the client is dropped. As in libpq, `allow` connects in TLS only when the server refuses plain text, `prefer` connects in plain text when the server refuses TLS or the handshake fails, a Unix socket never uses TLS, and certificate files TLS can't use stop only a connection that must encrypt. Through a bastion, TLS still runs end to end with the database and `verify-full` checks the database's own host name. A connection listing several servers, or asking for a kind of server, reaches the one its load's first session picked, so a load never spreads over several.
pub async fn connect_postgres(
    address: PostgresAddress<'_>,
) -> Result<(Client, Encryption), PostgresError> {
    Ok(open_postgres(address).await?.0)
}
