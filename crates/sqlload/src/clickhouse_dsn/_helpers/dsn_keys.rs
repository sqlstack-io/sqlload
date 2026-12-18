//! The connection keys a ClickHouse dsn gives.

use reqwest::Url;

use crate::clickhouse_dsn::constants::{
    FALSE_WORDS, PASSWORD_KEY, PLAIN_SCHEME, QUERY_KEYS, SECURE_KEY, SECURE_SCHEME, TLS_PORTS,
    TRUE_WORDS, USER_KEYS,
};
use crate::store_paths::main::unescape_partition_value::unescape_partition_value;

/// The keys `dsn` sets, by connection key name, percent-decoded: its address's host, port, user, password and database, then its query's, then `secure = true` when its query doesn't set it and the scheme is `clickhouses` or the port 443 or 8443, so a password never goes to a TLS port in plain text; or why it can't be read.
pub(crate) fn dsn_keys(dsn: &str) -> Result<Vec<(String, toml::Value)>, String> {
    let url = Url::parse(dsn).map_err(|error| format!("dsn is not a URL ({error})"))?;
    let secure_scheme = url.scheme() == SECURE_SCHEME;
    if !secure_scheme && url.scheme() != PLAIN_SCHEME {
        return Err(format!(
            "dsn starts with {:?}; write it as {PLAIN_SCHEME}://user:password@host:port/database, or {SECURE_SCHEME}:// for HTTPS",
            url.scheme()
        ));
    }
    let queried: Vec<(String, toml::Value)> = url
        .query_pairs()
        .map(|(key, text)| query_key(&key, &text))
        .collect::<Result<_, String>>()?;
    let tls_port = url.port().is_some_and(|port| TLS_PORTS.contains(&port));
    let sets_secure = queried.iter().any(|(key, _)| key == SECURE_KEY);
    let implied = (!sets_secure && (secure_scheme || tls_port))
        .then(|| (SECURE_KEY.to_owned(), toml::Value::Boolean(true)));
    Ok(address_keys(&url)
        .into_iter()
        .chain(queried)
        .chain(implied)
        .collect())
}

/// The host, port, user, password and database `url` names, each only when it names one.
fn address_keys(url: &Url) -> Vec<(String, toml::Value)> {
    let text = |value: Option<&str>| {
        value
            .filter(|text| !text.is_empty())
            .map(|text| toml::Value::String(unescape_partition_value(text)))
    };
    let database = url.path().trim_start_matches('/').split('/').next();
    [
        ("host", text(url.host_str())),
        (
            "port",
            url.port().map(|port| toml::Value::Integer(port.into())),
        ),
        (USER_KEYS[0], text(Some(url.username()))),
        (
            PASSWORD_KEY,
            url.password()
                .map(|password| toml::Value::String(unescape_partition_value(password))),
        ),
        ("database", text(database)),
    ]
    .into_iter()
    .filter_map(|(key, value)| Some((key.to_owned(), value?)))
    .collect()
}

/// Query key `key` with value `text` as a connection key of its type, or why SQLLoad can't take it from a dsn.
fn query_key(key: &str, text: &str) -> Result<(String, toml::Value), String> {
    let Some((_, integer)) = QUERY_KEYS.iter().find(|(name, _)| *name == key) else {
        let known: Vec<&str> = QUERY_KEYS.iter().map(|(name, _)| *name).collect();
        return Err(format!(
            "dsn sets {key:?}, which SQLLoad doesn't read from a dsn; set it as its own key, or use one of {}",
            known.join(", ")
        ));
    };
    let lower = text.to_ascii_lowercase();
    let value = match (
        *integer,
        TRUE_WORDS.contains(&lower.as_str()),
        FALSE_WORDS.contains(&lower.as_str()),
    ) {
        (true, _, _) => text
            .parse::<i64>()
            .map(toml::Value::Integer)
            .map_err(|_| format!("dsn sets {key} = {text:?}, which is not a whole number")),
        (false, true, _) => Ok(toml::Value::Boolean(true)),
        (false, _, true) => Ok(toml::Value::Boolean(false)),
        (false, false, false) => Err(format!(
            "dsn sets {key} = {text:?}, which is not true or false"
        )),
    }?;
    Ok((key.to_owned(), value))
}
