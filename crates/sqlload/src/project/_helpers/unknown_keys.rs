use sqlload_auth::connection_keys::main::connection_keys::connection_keys;
use sqlload_auth::connection_keys::models::KeyOwner;
use toml::Value;

use crate::project::constants::{
    PYTHON_SETTING_KEYS, PYTHON_SOURCE_KEYS, RENAMED_CONNECTION_KEYS, RENAMED_SCHEMA_KEY,
    REPLACED_CONNECTION_KEYS, SESSION_SETTING_KEYS, SESSION_SOURCE_KIND, SOURCE_ONLY_KEYS,
    TABLE_ONLY_KEYS, TABLE_SETTING_KEYS, WAREHOUSE_CONNECTION_KINDS,
};
use crate::similar_names::main::nearest_name::nearest_name;

/// Problems for every key under `[sources.*]` and `[sources.*.tables.*]` SQLLoad does not know.
pub(crate) fn unknown_keys(value: &Value) -> Vec<String> {
    let source_keys: Vec<&str> = SOURCE_ONLY_KEYS
        .iter()
        .chain(TABLE_SETTING_KEYS)
        .copied()
        .collect();
    let place = |source: &str, table: Option<&str>| match table {
        Some(table) => format!("[sources.{source}.tables.\"{table}\"]"),
        None => format!("[sources.{source}]"),
    };
    keys_problems(value, (&source_keys, &[]), &place)
}

/// Problems for every renamed key a `[connections.*]` table still sets, each naming the new key.
pub(crate) fn renamed_connection_keys(value: &Value) -> Vec<String> {
    let connections = value.get("connections").and_then(Value::as_table);
    connections
        .into_iter()
        .flatten()
        .filter_map(|(name, connection)| Some((name, connection.as_table()?)))
        .flat_map(|(name, connection)| changed_keys(name, connection))
        .collect()
}

/// The problems for the renamed and replaced keys the connection `name` still sets, and, on a warehouse kind SQLLoad connects to, the keys it sets that are SQLBuild's or that SQLLoad can't use yet; a kind SQLLoad doesn't know is left to the parser, which names the kind.
fn changed_keys(name: &str, connection: &toml::Table) -> Vec<String> {
    let kind = connection.get("kind").and_then(Value::as_str);
    let set = |(changed_kind, old, _): &&(&str, &str, &str)| {
        kind == Some(*changed_kind) && connection.contains_key(*old)
    };
    let renamed = RENAMED_CONNECTION_KEYS
        .iter()
        .filter(set)
        .map(|(_, old, new)| {
            format!("[connections.{name}]: {old} was renamed {new}; write {new} = ...")
        });
    let replaced = REPLACED_CONNECTION_KEYS
        .iter()
        .filter(set)
        .map(|(_, old, by)| format!("[connections.{name}]: {old} was replaced by {by}"));
    let not_for_sqlload = connection_keys(kind.unwrap_or_default())
        .into_iter()
        .filter(|_| kind.is_some_and(|kind| WAREHOUSE_CONNECTION_KINDS.contains(&kind)))
        .filter(|key| connection.contains_key(key.key))
        .filter_map(|key| match key.owner {
            KeyOwner::SqlBuild => Some(format!(
                "[connections.{name}]: {} is a SQLBuild setting, which SQLLoad doesn't read; remove it from SQLLoad's project",
                key.key
            )),
            KeyOwner::NotYetInSqlLoad => Some(format!(
                "[connections.{name}]: {} is a {} connection key SQLLoad can't use yet",
                key.key,
                kind.unwrap_or_default()
            )),
            KeyOwner::Connection | KeyOwner::NotYetInSqlBuild => None,
        });
    renamed.chain(replaced).chain(not_for_sqlload).collect()
}

/// Problems for every setting of Python sources and tables (`value` holds them as `sources`) SQLLoad does not know; `module` names each source's file.
pub(crate) fn unknown_python_keys(value: &Value, module: &dyn Fn(&str) -> String) -> Vec<String> {
    let source_keys: Vec<&str> = PYTHON_SOURCE_KEYS
        .iter()
        .chain(TABLE_SETTING_KEYS)
        .chain(PYTHON_SETTING_KEYS)
        .copied()
        .collect();
    let place = |source: &str, table: Option<&str>| match table {
        Some(table) => format!("Python table {table} ({})", module(source)),
        None => format!("Python source {source} ({})", module(source)),
    };
    keys_problems(value, (&source_keys, PYTHON_SETTING_KEYS), &place)
}

/// Problems for unknown keys; `keys` are the source's keys and the keys tables take besides the shared ones; a `session` source and its tables also take [`SESSION_SETTING_KEYS`].
fn keys_problems(
    value: &Value,
    (source_keys, table_extra): (&[&str], &[&str]),
    place: &dyn Fn(&str, Option<&str>) -> String,
) -> Vec<String> {
    let Some(sources) = value.get("sources").and_then(Value::as_table) else {
        return Vec::new();
    };
    let table_keys: Vec<&str> = TABLE_ONLY_KEYS
        .iter()
        .chain(TABLE_SETTING_KEYS)
        .chain(table_extra)
        .copied()
        .collect();
    let mut problems: Vec<String> = Vec::new();
    for (source_name, source) in sources {
        let Some(source) = source.as_table() else {
            continue;
        };
        let session = source.get("kind").and_then(Value::as_str) == Some(SESSION_SOURCE_KIND);
        let extra: &[&str] = if session { SESSION_SETTING_KEYS } else { &[] };
        let source_keys: Vec<&str> = source_keys.iter().chain(extra).copied().collect();
        let table_keys: Vec<&str> = table_keys.iter().chain(extra).copied().collect();
        let source_place = place(source_name, None);
        problems.extend(source.keys().filter(|key| *key == RENAMED_SCHEMA_KEY).map(|_| {
            format!("{source_place}: schema was renamed destination_schema (the schema tables land in); the source schema goes in include, such as \"dbo.*\"")
        }));
        let keys = source.keys().filter(|key| *key != RENAMED_SCHEMA_KEY);
        problems.extend(unknown_in(keys, &source_keys, &source_place));
        let tables = source.get("tables").and_then(Value::as_table);
        for (table_name, table) in tables.into_iter().flatten() {
            let keys = table.as_table().map(|table| table.keys());
            let table_place = place(source_name, Some(table_name));
            problems.extend(
                keys.map(|keys| unknown_in(keys, &table_keys, &table_place))
                    .into_iter()
                    .flatten(),
            );
        }
    }
    problems
}

fn unknown_in<'a>(
    keys: impl Iterator<Item = &'a String>,
    known: &[&str],
    place: &str,
) -> Vec<String> {
    keys.filter(|key| !known.contains(&key.as_str()))
        .map(|key| unknown_key_problem(key, known, place))
        .collect()
}

fn unknown_key_problem(key: &str, known: &[&str], place: &str) -> String {
    let hint = nearest_name(key, known.iter().copied())
        .map(|nearest| format!("; did you mean {nearest:?}?"))
        .unwrap_or_default();
    format!("unknown key {key:?} in {place}{hint}")
}
