//! The JSON Schema of a project's connections and targets, so a caller such as SQLBuild can check that every option it passes on reaches SQLLoad.

use crate::project::models::{ConnectionConfig, TargetConfig};

/// The JSON Schema (draft 2020-12) of a project file's `[connections]` and `[targets]`, with each connection's `load_method` routes under `$defs`.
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
        "$defs": generator.take_definitions(true),
    })
}
