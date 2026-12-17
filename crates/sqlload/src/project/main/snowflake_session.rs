//! The Snowflake session a `snowflake` source reads in.

use sqlload_auth::auth::models::SnowflakeConfig;

use crate::project::main::snowflake_auth::snowflake_auth;
use crate::project::main::snowflake_settings::snowflake_settings;
use crate::project::models::{ConnectionConfig, ProjectConfig, SourceConfig};
use crate::snowflake_source::constants::SESSION_SCHEMA;

/// The session a `snowflake` source reads in: its connection's account, credentials, role and database, on the source's `warehouse` or else the connection's.
pub fn snowflake_session(
    project: &ProjectConfig,
    source: &SourceConfig,
) -> Result<SnowflakeConfig, String> {
    let Some(
        connection @ ConnectionConfig::Snowflake {
            account,
            user,
            role,
            warehouse,
            database,
            base_url,
            ..
        },
    ) = project.connections.get(&source.connection)
    else {
        return Err(format!(
            "connection {:?} is not a snowflake connection",
            source.connection
        ));
    };
    Ok(SnowflakeConfig {
        account: account.clone(),
        user: user.clone(),
        auth: snowflake_auth(connection)
            .map_err(|problem| format!("connection {:?} {problem}", source.connection))?,
        role: role.clone(),
        warehouse: source.warehouse.clone().or_else(|| warehouse.clone()),
        database: database.clone().ok_or_else(|| {
            format!(
                "connection {:?} names no database, which a Snowflake source reads through; set database on it",
                source.connection
            )
        })?,
        schema: SESSION_SCHEMA.to_owned(),
        base_url: base_url.clone(),
        session: snowflake_settings(connection)
            .map_err(|problem| format!("connection {:?} {problem}", source.connection))?,
    })
}
