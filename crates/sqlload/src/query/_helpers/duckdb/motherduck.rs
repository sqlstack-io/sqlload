//! A MotherDuck database opened natively, through DuckDB's `motherduck` extension.

use crate::adapters::duckdb::constants::MOTHERDUCK_TOKEN_VARIABLES;
use crate::project::constants::MOTHERDUCK_PREFIX;
use crate::project::main::motherduck_path::motherduck_path;
use crate::query::constants::MOTHERDUCK_TOKEN_OPTION;
use crate::query::errors::QueryError;
use sqlload_auth::auth::models::Secret;

/// What DuckDB opens for `database` signed in with `token` (else the first set `motherduck_token` variable `variable` reads), and the path messages show without the token.
pub(crate) fn connection_string(
    database: Option<&str>,
    token: Option<&Secret>,
    variable: impl Fn(&str) -> Option<String>,
) -> Result<(String, String), QueryError> {
    let parts = motherduck_path(database.unwrap_or_default());
    if parts.options.to_ascii_lowercase().contains("token") {
        return Err(QueryError::Connect(
            "a motherduck connection's database holds a token; set it in token instead".to_owned(),
        ));
    }
    let shown = format!("{MOTHERDUCK_PREFIX}{}", parts.name.unwrap_or_default());
    let token = token
        .map(|token| token.expose().to_owned())
        .or_else(|| MOTHERDUCK_TOKEN_VARIABLES.iter().find_map(|name| variable(name)))
        .filter(|token| !token.is_empty())
        .ok_or_else(|| {
            QueryError::Connect(format!(
                "{shown} needs a MotherDuck token: set token on the connection or the motherduck_token variable"
            ))
        })?;
    let mut options: Vec<String> = parts
        .options
        .split('&')
        .filter(|option| !option.is_empty())
        .map(str::to_owned)
        .collect();
    options.push(format!("{MOTHERDUCK_TOKEN_OPTION}{}", encoded(&token)));
    Ok((format!("{shown}?{}", options.join("&")), shown))
}

/// `value` percent-encoded for a connection string's query, keeping only unreserved characters.
fn encoded(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}
