//! Which of a connection's listed servers a session reaches, picked as libpq picks.

use tokio_postgres::Client;

use crate::postgres_source::errors::PostgresError;
use crate::postgres_source::main::open_postgres::open_postgres;
use crate::postgres_source::models::{
    LoadBalanceHosts, PostgresAddress, SessionCancel, TargetSessionAttrs,
};
use sqlload_auth::postgres_tls::models::Encryption;

/// The first of `address`'s servers that accepts a session and is the kind `target_session_attrs` asks for, as libpq picks: in their order, or a random one with `load_balance_hosts = "random"`, and for `prefer-standby` any server once no standby is reachable. Its index, session and what cancels the session's statements, or every server's reason.
pub(crate) async fn pick_server(
    address: &PostgresAddress<'_>,
) -> Result<(usize, ((Client, Encryption), SessionCancel)), PostgresError> {
    let order: Vec<usize> = match address.load_balance_hosts {
        LoadBalanceHosts::Random => shuffled(address.servers.len()),
        LoadBalanceHosts::Disable => (0..address.servers.len()).collect(),
    };
    let passes = match address.target_session_attrs {
        TargetSessionAttrs::PreferStandby => {
            vec![TargetSessionAttrs::Standby, TargetSessionAttrs::Any]
        }
        wanted => vec![wanted],
    };
    let mut reasons: Vec<String> = Vec::new();
    let mut failures: Vec<PostgresError> = Vec::new();
    let mut mismatched = false;
    for wanted in passes {
        for &index in &order {
            let server = address.at(address.servers[index]);
            match Box::pin(open_postgres(server.clone())).await {
                Err(error) => {
                    reasons.push(error.to_string());
                    failures.push(error);
                }
                Ok(connected) => match server_kind(&connected.0.0, wanted).await {
                    Ok(None) => return Ok((index, connected)),
                    Ok(Some(kind)) => {
                        reasons.push(format!("{} is {kind}", server.shown()));
                        mismatched = true;
                    }
                    Err(error) => {
                        let error = PostgresError::Query(error);
                        reasons.push(format!("{}: {error}", server.shown()));
                        failures.push(error);
                    }
                },
            }
        }
    }
    let wanted = match address.target_session_attrs {
        TargetSessionAttrs::Any => "",
        TargetSessionAttrs::ReadWrite => " read-write",
        TargetSessionAttrs::ReadOnly => " read-only",
        TargetSessionAttrs::Primary => " primary",
        TargetSessionAttrs::Standby | TargetSessionAttrs::PreferStandby => " standby",
    };
    Err(PostgresError::NoServer {
        address: address.listed(),
        reason: format!(
            "no{wanted} server accepted a session ({})",
            reasons.join("; ")
        ),
        failures,
        mismatched,
    })
}

/// `None` when the server `client` is on is the kind `wanted`, else what it is instead, checked as libpq checks it.
async fn server_kind(
    client: &Client,
    wanted: TargetSessionAttrs,
) -> Result<Option<&'static str>, tokio_postgres::Error> {
    let (query, yes, no) = match wanted {
        TargetSessionAttrs::Any | TargetSessionAttrs::PreferStandby => return Ok(None),
        TargetSessionAttrs::ReadWrite | TargetSessionAttrs::ReadOnly => (
            "SELECT current_setting('transaction_read_only') = 'on'",
            "read-only",
            "read-write",
        ),
        TargetSessionAttrs::Primary | TargetSessionAttrs::Standby => (
            "SELECT pg_catalog.pg_is_in_recovery()",
            "a standby",
            "a primary",
        ),
    };
    let flagged: bool = client.query_one(query, &[]).await?.get(0);
    let matches = match wanted {
        TargetSessionAttrs::ReadOnly | TargetSessionAttrs::Standby => flagged,
        _ => !flagged,
    };
    Ok((!matches).then_some(if flagged { yes } else { no }))
}

/// The indexes `0..count` in a random order, drawn afresh each call.
fn shuffled(count: usize) -> Vec<usize> {
    use std::hash::BuildHasher;
    let mut order: Vec<usize> = (0..count).collect();
    for last in (1..count).rev() {
        let draw = std::collections::hash_map::RandomState::new().hash_one(last);
        order.swap(last, (draw % (last as u64 + 1)) as usize);
    }
    order
}
