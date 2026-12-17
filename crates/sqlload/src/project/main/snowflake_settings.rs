//! A Snowflake connection's session parameters and timeouts.

use std::time::Duration;

use sqlload_auth::auth::models::SnowflakeSessionSettings;

use crate::project::constants::{SQL_API_SESSION_PARAMETERS, SQLLOAD_SNOWFLAKE_PARAMETERS};
use crate::project::main::snowflake_auth::snowflake_auth;
use crate::project::models::ConnectionConfig;

/// The session settings of Snowflake connection `connection`, or why one of its session parameters can't be used: SQLLoad sets it itself because results must come back in its form, or Snowflake's SQL API refuses it and the connection signs in with a bearer token.
pub fn snowflake_settings(
    connection: &ConnectionConfig,
) -> Result<SnowflakeSessionSettings, String> {
    let ConnectionConfig::Snowflake {
        session_parameters,
        login_timeout,
        network_timeout,
        ..
    } = connection
    else {
        return Ok(SnowflakeSessionSettings::default());
    };
    for (name, seconds) in [
        ("login_timeout", login_timeout),
        ("network_timeout", network_timeout),
    ] {
        if *seconds == Some(0) {
            return Err(format!(
                "{name} = 0 would let no request finish; set the seconds a request may take, or leave it unset"
            ));
        }
    }
    let driver_only = snowflake_auth(connection).is_ok_and(|auth| auth.driver_only());
    let mut parameters: std::collections::BTreeMap<String, String> =
        std::collections::BTreeMap::new();
    for (name, value) in session_parameters {
        let upper = name.to_ascii_uppercase();
        if SQLLOAD_SNOWFLAKE_PARAMETERS.contains(&upper.as_str()) {
            return Err(format!(
                "session_parameters.{name} is one SQLLoad sets itself, as its statements depend on it: how results come back, how loaded values are read, how names resolve, or whether statements commit; remove it"
            ));
        }
        if !driver_only && !SQL_API_SESSION_PARAMETERS.contains(&upper.as_str()) {
            return Err(format!(
                "session_parameters.{name} can't be set through Snowflake's SQL API, which this connection's statements run through; it takes only {}",
                SQL_API_SESSION_PARAMETERS.join(", ")
            ));
        }
        let text = match value {
            serde_json::Value::String(text) => text.clone(),
            serde_json::Value::Bool(_) | serde_json::Value::Number(_) => value.to_string(),
            serde_json::Value::Null
            | serde_json::Value::Array(_)
            | serde_json::Value::Object(_) => {
                return Err(format!(
                    "session_parameters.{name} must be text, a number or true or false"
                ));
            }
        };
        if parameters.insert(upper.clone(), text).is_some() {
            return Err(format!(
                "session_parameters sets {upper} more than once, in different cases; keep one"
            ));
        }
    }
    Ok(SnowflakeSessionSettings {
        session_parameters: parameters,
        login_timeout: login_timeout.map(Duration::from_secs),
        network_timeout: network_timeout.map(Duration::from_secs),
    })
}
