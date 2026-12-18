//! Complete ClickHouse connections from their `dsn`.

use crate::clickhouse_dsn::_helpers::dsn_keys::dsn_keys;
use crate::clickhouse_dsn::constants::{CLICKHOUSE_KIND, DSN_KEY, PASSWORD_KEY, USER_KEYS};

/// `value` with each ClickHouse connection's keys it doesn't set taken from its `dsn`, as clickhouse-connect takes them: `user:password@host:port/database`, percent-decoded, the password only with the dsn's own user, and the query's `secure`, `verify`, `connect_timeout` and `send_receive_timeout`; keys the connection sets win. Every problem, such as a dsn that isn't a URL or a query key SQLLoad can't use, is returned.
pub fn with_clickhouse_dsn(mut value: toml::Value) -> Result<toml::Value, Vec<String>> {
    let Some(toml::Value::Table(connections)) = value.get_mut("connections") else {
        return Ok(value);
    };
    let mut problems: Vec<String> = Vec::new();
    for (name, connection) in connections.iter_mut() {
        match completed(connection) {
            Ok(Some(table)) => *connection = toml::Value::Table(table),
            Ok(None) => {}
            Err(problem) => problems.push(format!("[connections.{name}]: {problem}")),
        }
    }
    match problems.is_empty() {
        true => Ok(value),
        false => Err(problems),
    }
}

/// `connection` with its unset keys filled from its dsn; `None` when it isn't a ClickHouse connection with one.
fn completed(connection: &toml::Value) -> Result<Option<toml::Table>, String> {
    let Some(table) = connection.as_table() else {
        return Ok(None);
    };
    let kind = table.get("kind").and_then(toml::Value::as_str);
    let (Some(CLICKHOUSE_KIND), Some(dsn)) =
        (kind, table.get(DSN_KEY).and_then(toml::Value::as_str))
    else {
        return Ok(None);
    };
    let keys = dsn_keys(dsn)?;
    let given_user = USER_KEYS.iter().any(|key| table.contains_key(*key));
    let dsn_password = keys.iter().any(|(key, _)| key == PASSWORD_KEY);
    if given_user && dsn_password && !table.contains_key(PASSWORD_KEY) {
        return Err("dsn holds a password for its own user, but the connection sets another user; set that user's password, or take the user from the dsn too".to_owned());
    }
    let mut filled = table.clone();
    for (key, value) in keys {
        let taken = filled.contains_key(&key) || (USER_KEYS.contains(&key.as_str()) && given_user);
        if !taken {
            filled.insert(key, value);
        }
    }
    Ok(Some(filled))
}
