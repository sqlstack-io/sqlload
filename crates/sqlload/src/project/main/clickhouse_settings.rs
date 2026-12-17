//! A ClickHouse connection's own settings.

use crate::adapters::clickhouse::constants::{INSERT_SETTINGS, SESSION_SETTINGS};
use crate::project::models::ConnectionConfig;

/// The settings ClickHouse connection `connection` sends with every request, as text by name, or why one can't be used: it sets a setting SQLLoad sends itself to another value, or its value is not text, a number or true or false.
pub fn clickhouse_settings(connection: &ConnectionConfig) -> Result<Vec<(String, String)>, String> {
    let ConnectionConfig::ClickHouse { settings, .. } = connection else {
        return Ok(Vec::new());
    };
    let mut sent: Vec<(String, String)> = Vec::with_capacity(settings.len());
    for (name, value) in settings {
        let text = match value {
            serde_json::Value::String(text) => text.clone(),
            serde_json::Value::Bool(flag) => u8::from(*flag).to_string(),
            serde_json::Value::Number(number) => number.to_string(),
            serde_json::Value::Null
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_) => {
                return Err(format!(
                    "settings.{name} must be text, a number or true or false"
                ));
            }
        };
        let own = SESSION_SETTINGS
            .iter()
            .chain(INSERT_SETTINGS)
            .find(|(own, _)| *own == name.as_str());
        if let Some((_, required)) = own
            && !text.trim().eq_ignore_ascii_case(required)
        {
            return Err(format!(
                "settings.{name} = {text:?} overrides a setting SQLLoad runs with ({name} = {required:?}); remove it"
            ));
        }
        if own.is_none() {
            sent.push((name.clone(), text));
        }
    }
    Ok(sent)
}
