//! The server a load's sessions reach.

use crate::postgres_hosts::_helpers::pick_server::pick_server;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::models::PostgresAddress;

/// `address` narrowed to the server its load reaches, picking it first when no session of the load has, for sessions SQLLoad opens itself, such as the replication session and its relay.
pub async fn pinned_server<'a>(
    address: &PostgresAddress<'a>,
) -> Result<PostgresAddress<'a>, PostgresError> {
    if !address.picks() {
        return Ok(address.clone());
    }
    let index = match address.pins {
        Some((pins, name)) => {
            *pins
                .cell(name)
                .get_or_try_init(|| async { Ok::<_, PostgresError>(pick_server(address).await?.0) })
                .await?
        }
        None => pick_server(address).await?.0,
    };
    Ok(address.at(address.servers[index]))
}
