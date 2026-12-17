use serde_json::Value;

use crate::auth::models::SnowflakeSessionSettings;

/// The session parameters a session starts with: the connection's, then `own` (an object, or null), which win.
pub fn session_parameters(settings: &SnowflakeSessionSettings, own: Value) -> Value {
    let mut parameters: serde_json::Map<String, Value> = settings
        .session_parameters
        .iter()
        .map(|(name, value)| (name.clone(), Value::from(value.as_str())))
        .collect();
    if let Value::Object(own) = own {
        parameters.extend(own);
    }
    Value::Object(parameters)
}
