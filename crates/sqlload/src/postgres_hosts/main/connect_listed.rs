//! A session on one of the servers a Postgres connection lists.

use tokio_postgres::Client;

use crate::postgres_hosts::main::open_listed::open_listed;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::PostgresAddress;
use sqlload_auth::postgres_tls::models::Encryption;

/// A session on the server `address`'s load reaches: the one its first session picked (see [`pick_server`]), which this session picks when it is the first, so a load never spreads over several.
pub async fn connect_listed(
    address: &PostgresAddress<'_>,
) -> Result<(Client, Encryption), PostgresError> {
    Ok(open_listed(address).await?.0)
}
