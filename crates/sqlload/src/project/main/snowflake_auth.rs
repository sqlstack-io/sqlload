//! How a Snowflake connection signs in, read from the keys the Snowflake connector takes.

use crate::project::constants::{
    SNOWFLAKE_KEY_PAIR_AUTHENTICATOR, SNOWFLAKE_OAUTH_AUTHENTICATOR, SNOWFLAKE_PAT_AUTHENTICATOR,
};
use crate::project::models::ConnectionConfig;
use sqlload_auth::auth::models::AuthConfig;

/// The sign-in `connection` (a Snowflake one) asks for with `authenticator` and the keys it reads, as the Snowflake connector reads them, or why SQLLoad can't sign in that way.
pub fn snowflake_auth(connection: &ConnectionConfig) -> Result<AuthConfig, String> {
    let ConnectionConfig::Snowflake {
        authenticator,
        token,
        private_key_file,
        oauth_client_id,
        oauth_client_secret,
        oauth_redirect_uri,
        ..
    } = connection
    else {
        return Err(format!(
            "a {} connection is not a Snowflake one",
            connection.kind()
        ));
    };
    let ways = format!(
        "sign in with private_key_file, authenticator = \"{SNOWFLAKE_PAT_AUTHENTICATOR}\" and token, or authenticator = \"{SNOWFLAKE_OAUTH_AUTHENTICATOR}\""
    );
    let authenticator: Option<String> = authenticator.as_deref().map(str::to_lowercase);
    match (authenticator.as_deref(), private_key_file) {
        (None | Some(SNOWFLAKE_KEY_PAIR_AUTHENTICATOR), Some(file)) => Ok(AuthConfig::KeyPair {
            private_key_file: file.clone(),
        }),
        (Some(SNOWFLAKE_KEY_PAIR_AUTHENTICATOR), None) => Err(format!(
            "authenticator = \"{SNOWFLAKE_KEY_PAIR_AUTHENTICATOR}\" needs private_key_file"
        )),
        (Some(SNOWFLAKE_PAT_AUTHENTICATOR), _) => token
            .clone()
            .map(|token| AuthConfig::Pat { token })
            .ok_or_else(|| {
                format!("authenticator = \"{SNOWFLAKE_PAT_AUTHENTICATOR}\" needs token")
            }),
        (Some(SNOWFLAKE_OAUTH_AUTHENTICATOR), _) => Ok(AuthConfig::OauthAuthorizationCode {
            client_id: oauth_client_id.clone(),
            client_secret: oauth_client_secret.clone(),
            redirect_uri: oauth_redirect_uri.clone(),
        }),
        (None, None) => Err(format!(
            "it names no authenticator, so it signs in with a password, which SQLLoad can't do yet; {ways}"
        )),
        (Some(other), _) => Err(format!(
            "authenticator {other:?} is not one SQLLoad signs in with yet; {ways}"
        )),
    }
}
