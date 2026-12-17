//! A ClickHouse connection's own settings.

use crate::adapters::clickhouse::constants::{
    HTTP_CONTROL_PARAMETERS, INSERT_SETTINGS, QUERY_PARAMETER_PREFIX, SESSION_SETTINGS,
};
use crate::project::models::ConnectionConfig;

/// The settings ClickHouse connection `connection` sends with every request, as text by name, or why one can't be used: it is a parameter ClickHouse's HTTP interface reads as a control of the request, it sets a setting SQLLoad sends itself to another value, or its value is not text, a number or true or false; or why its `connect_timeout` or `send_receive_timeout` can't be used.
pub fn clickhouse_settings(connection: &ConnectionConfig) -> Result<Vec<(String, String)>, String> {
    let ConnectionConfig::ClickHouse {
        settings,
        connect_timeout,
        send_receive_timeout,
        ..
    } = connection
    else {
        return Ok(Vec::new());
    };
    if *send_receive_timeout == Some(0) {
        return Err("send_receive_timeout = 0 would let no request finish; set the seconds a request may take, or leave it unset for 6 hours".to_owned());
    }
    if *connect_timeout == Some(0) {
        return Err("connect_timeout = 0 would let no connection open; set the seconds opening one may take, or leave it unset for 15".to_owned());
    }
    let mut sent: Vec<(String, String)> = Vec::with_capacity(settings.len());
    for (name, value) in settings {
        if HTTP_CONTROL_PARAMETERS.contains(&name.as_str())
            || name.starts_with(QUERY_PARAMETER_PREFIX)
        {
            return Err(format!(
                "settings.{name} is not a ClickHouse setting but a parameter of the HTTP request, which SQLLoad sets itself; remove it"
            ));
        }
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
