//! The JSON Schema of a project's connections and targets, so a caller such as SQLBuild can check that every option it passes on reaches SQLLoad.

use sqlload_auth::connection_keys::main::connection_keys::connection_keys;
use sqlload_auth::connection_keys::models::KeyOwner;

use crate::project::constants::{
    CONNECTION_OWNER, NOT_YET_IN_SQLBUILD_OWNER, NOT_YET_IN_SQLLOAD_OWNER, SHARED_CONNECTION_KINDS,
    SNOWFLAKE_AUTHENTICATORS, SQL_API_SESSION_PARAMETERS, SQLBUILD_OWNER,
    SQLLOAD_SNOWFLAKE_PARAMETERS,
};
use crate::project::models::{ConnectionConfig, TargetConfig};

/// The JSON Schema (draft 2020-12) of a project file's `[connections]` and `[targets]`, with each connection's `load_method` routes under `$defs`, and under `x-connection-keys` every key of the warehouses SQLBuild shares, tagged `connection` (SQLBuild hands it to SQLLoad), `sqlbuild` (SQLBuild keeps it), `not_in_sqlload_yet` (SQLBuild's models use it; a load through the connection is refused) or `not_in_sqlbuild_yet` (SQLLoad uses it; SQLBuild's models can't). Under `x-connection-values`, the values of a shared key SQLLoad takes only some of: Snowflake's `authenticator` values it signs in with (compared lowercased; a private key signs in with the key pair whatever `authenticator` says), and the `session_parameters` it refuses (`sqlload_sets`, which it sets itself) or, on any sign-in but a password, password with MFA or workload identity, takes only from a list (`sql_api_takes`, what Snowflake's SQL API accepts), names compared upper-cased.
pub fn config_schema() -> serde_json::Value {
    let mut generator = schemars::generate::SchemaSettings::draft2020_12().into_generator();
    let connection = generator.subschema_for::<ConnectionConfig>();
    let target = generator.subschema_for::<TargetConfig>();
    serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "SQLLoad connections and targets",
        "type": "object",
        "properties": {
            "connections": { "type": "object", "additionalProperties": connection },
            "targets": { "type": "object", "additionalProperties": target },
        },
        "x-connection-keys": SHARED_CONNECTION_KINDS
            .iter()
            .map(|kind| (kind.to_string(), owners(kind)))
            .collect::<serde_json::Map<_, _>>(),
        "x-connection-values": {
            "snowflake": {
                "authenticator": SNOWFLAKE_AUTHENTICATORS,
                "session_parameters": {
                    "sqlload_sets": SQLLOAD_SNOWFLAKE_PARAMETERS,
                    "sql_api_takes": SQL_API_SESSION_PARAMETERS,
                },
            },
        },
        "$defs": generator.take_definitions(true),
    })
}

/// Each key of a `kind` connection, mapped to the tool that reads it.
fn owners(kind: &str) -> serde_json::Value {
    connection_keys(kind)
        .into_iter()
        .map(|key| {
            let owner = match key.owner {
                KeyOwner::Connection => CONNECTION_OWNER,
                KeyOwner::SqlBuild => SQLBUILD_OWNER,
                KeyOwner::NotYetInSqlLoad => NOT_YET_IN_SQLLOAD_OWNER,
                KeyOwner::NotYetInSqlBuild => NOT_YET_IN_SQLBUILD_OWNER,
            };
            (key.key.to_owned(), serde_json::Value::from(owner))
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}
