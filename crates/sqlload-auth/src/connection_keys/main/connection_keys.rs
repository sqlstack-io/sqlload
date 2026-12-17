use crate::connection_keys::constants::CONNECTION_KEYS;
use crate::connection_keys::models::ConnectionKey;

/// Every key a connection of `kind` takes, with the tool that reads it; empty for a kind neither tool shares.
pub fn connection_keys(kind: &str) -> Vec<ConnectionKey> {
    CONNECTION_KEYS
        .iter()
        .filter(|key| key.kind == kind)
        .copied()
        .collect()
}
