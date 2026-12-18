//! A session on one of the servers a Postgres connection lists.

use tokio_postgres::Client;

use crate::postgres_hosts::_helpers::pick_server::pick_server;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::main::connect_postgres::connect_postgres;
use crate::postgres_source::models::PostgresAddress;
use sqlload_auth::postgres_tls::models::Encryption;

/// A session on the server `address`'s load reaches: the one its first session picked (see [`pick_server`]), which this session picks when it is the first, so a load never spreads over several.
pub async fn connect_listed(
    address: &PostgresAddress<'_>,
) -> Result<(Client, Encryption), PostgresError> {
    let Some((pins, name)) = address.pins else {
        return Ok(pick_server(address).await?.1);
    };
    let mut opened = None;
    let index = *pins
        .cell(name)
        .get_or_try_init(|| async {
            let (index, connected) = pick_server(address).await?;
            opened = Some(connected);
            Ok::<_, PostgresError>(index)
        })
        .await?;
    match opened {
        Some(connected) => Ok(connected),
        None => connect_postgres(address.at(address.servers[index])).await,
    }
}
