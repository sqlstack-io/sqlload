//! The JSON Schema of the options a caller's session takes for each warehouse, so a caller passes on exactly these keys of its warehouse connection.

use crate::adapters::duckdb::models::MotherDuckCallerOptions;
use crate::adapters::session::models::{
    BigQuerySessionOptions, DatabricksSessionOptions, NoSessionOptions,
};
use crate::adapters::snowflake::models::SnowflakeCallerOptions;

/// The JSON Schema (draft 2020-12) of a session's `options` by connection kind, as [`SessionConnection::kind`](crate::adapters::session::models::SessionConnection::kind) spells it. Each option's `x-sqlload-applies-to` lists the loads it applies to: `sources`, a project's sources, and `python_tables`, tables whose rows the caller's host writes; a caller passes an option to every session whose loads it applies to.
pub fn session_options_schema() -> serde_json::Value {
    let mut generator = schemars::generate::SchemaSettings::draft2020_12().into_generator();
    let none = generator.subschema_for::<NoSessionOptions>();
    let kinds = serde_json::json!({
        "duckdb": none,
        "motherduck": generator.subschema_for::<MotherDuckCallerOptions>(),
        "snowflake": generator.subschema_for::<SnowflakeCallerOptions>(),
        "databricks": generator.subschema_for::<DatabricksSessionOptions>(),
        "bigquery": generator.subschema_for::<BigQuerySessionOptions>(),
        "clickhouse": none,
        "postgres": none,
    });
    serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "SQLLoad session options by connection kind",
        "type": "object",
        "properties": kinds,
        "additionalProperties": false,
        "$defs": generator.take_definitions(true),
    })
}
