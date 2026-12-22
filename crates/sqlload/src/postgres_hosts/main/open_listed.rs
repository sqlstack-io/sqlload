//! A session on one of the servers a Postgres connection lists.

use tokio_postgres::Client;

use crate::postgres_hosts::_helpers::pick_server::pick_server;
use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::main::open_postgres::open_postgres;
use crate::postgres_source::models::{PostgresAddress, SessionCancel};
use sqlload_auth::postgres_tls::models::Encryption;

/// A session for [`connect_listed`](super::connect_listed::connect_listed) (see there), and what cancels the statement it runs.
pub(crate) async fn open_listed(
    address: &PostgresAddress<'_>,
) -> Result<((Client, Encryption), SessionCancel), PostgresError> {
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
        None => open_postgres(address.at(address.servers[index])).await,
    }
}
