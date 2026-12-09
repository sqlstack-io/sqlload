use serde::Deserialize;
use serde::de::IgnoredAny;

use crate::auth::models::Secret;
use crate::settings::constants::DEFAULT_CLICKHOUSE_USER;

/// A ClickHouse server, reached over its HTTP interface.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseSettings {
    /// `localhost` when unset.
    #[serde(default = "crate::settings::_helpers::defaults::clickhouse_host")]
    pub host: String,
    /// 8443 with `secure = true`, else 8123, when unset.
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub user: Option<String>,
    /// Another name for `user`, which it overrides.
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<Secret>,
    /// HTTPS instead of HTTP.
    #[serde(default)]
    pub secure: bool,
    #[serde(default)]
    pub database: Option<IgnoredAny>,
    #[serde(default)]
    pub verify: Option<IgnoredAny>,
    #[serde(default)]
    pub settings: Option<IgnoredAny>,
    #[serde(default)]
    pub dsn: Option<IgnoredAny>,
    #[serde(default)]
    pub connect_timeout: Option<IgnoredAny>,
    #[serde(default)]
    pub send_receive_timeout: Option<IgnoredAny>,
}

impl ClickHouseSettings {
    /// The user to sign in as: `username`, else `user`, else `default`.
    pub fn user(&self) -> &str {
        self.username
            .as_deref()
            .or(self.user.as_deref())
            .unwrap_or(DEFAULT_CLICKHOUSE_USER)
    }
}

/// A DuckDB database file, or `:memory:`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DuckDbSettings {
    pub database: String,
    #[serde(default)]
    pub read_only: Option<IgnoredAny>,
    #[serde(default)]
    pub extensions: Option<IgnoredAny>,
    #[serde(default)]
    pub settings: Option<IgnoredAny>,
    #[serde(default)]
    pub attach: Option<IgnoredAny>,
}

/// A MotherDuck database.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MotherDuckSettings {
    /// The database, with or without `md:`; the account's default database when unset.
    #[serde(default)]
    pub database: Option<String>,
    /// The access token; the `motherduck_token` or `MOTHERDUCK_TOKEN` environment variable when unset.
    #[serde(default)]
    pub token: Option<Secret>,
    #[serde(default)]
    pub extensions: Option<IgnoredAny>,
    #[serde(default)]
    pub settings: Option<IgnoredAny>,
    #[serde(default)]
    pub attach: Option<IgnoredAny>,
}

/// One warehouse's connection settings, chosen by `kind`.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WarehouseSettings {
    #[serde(rename = "clickhouse")]
    ClickHouse(ClickHouseSettings),
    #[serde(rename = "duckdb")]
    DuckDb(DuckDbSettings),
    #[serde(rename = "motherduck")]
    MotherDuck(MotherDuckSettings),
}

/// One row of the parity table: settings for a warehouse and what SQLLoad and SQLBuild must both conclude.
#[derive(Debug, Clone, Copy)]
pub struct ParityCase {
    pub description: &'static str,
    /// The warehouse, as SQLBuild's `adapter` and SQLLoad's `kind` name it.
    pub warehouse: &'static str,
    /// The connection's keys as TOML, without `kind`.
    pub settings: &'static str,
    /// Text the refusal contains; `None` when SQLLoad can open the connection.
    pub expected_refusal: Option<&'static str>,
}
