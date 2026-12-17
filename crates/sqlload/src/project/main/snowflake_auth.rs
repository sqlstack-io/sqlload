//! How a Snowflake connection signs in, read from the keys the Snowflake connector takes.

use crate::project::constants::{
    SNOWFLAKE_AUTHENTICATORS, SNOWFLAKE_CLIENT_CREDENTIALS_AUTHENTICATOR,
    SNOWFLAKE_KEY_PAIR_AUTHENTICATOR, SNOWFLAKE_OAUTH_AUTHENTICATOR,
    SNOWFLAKE_OAUTH_TOKEN_AUTHENTICATOR, SNOWFLAKE_PASSWORD_AUTHENTICATOR,
    SNOWFLAKE_PASSWORD_MFA_AUTHENTICATOR, SNOWFLAKE_PAT_AUTHENTICATOR,
    SNOWFLAKE_WORKLOAD_IDENTITY_AUTHENTICATOR,
};
use crate::project::models::ConnectionConfig;
use sqlload_auth::auth::models::{AuthConfig, WorkloadProvider};

/// The sign-in `connection` (a Snowflake one) asks for, as the Snowflake connector reads its keys, or why SQLLoad can't sign in that way. As in the connector, a private key means a key pair whatever `authenticator` says, `private_key_file` wins over `private_key`, with no `authenticator` it signs in with `password`, and only a token, OAuth or workload identity sign-in may leave out `user`, as Snowflake finds the user from what signs in.
pub fn snowflake_auth(connection: &ConnectionConfig) -> Result<AuthConfig, String> {
    let auth = connector_sign_in(connection)?;
    let without_user = matches!(
        auth,
        AuthConfig::Pat { .. }
            | AuthConfig::Oauth { .. }
            | AuthConfig::OauthClientCredentials { .. }
            | AuthConfig::OauthAuthorizationCode { .. }
            | AuthConfig::WorkloadIdentity { .. }
    );
    match connection {
        ConnectionConfig::Snowflake { user, .. } if user.is_empty() && !without_user => Err(
            "this sign-in needs user; only a token, OAuth or workload identity sign-in may leave it out".to_owned(),
        ),
        _ => Ok(auth),
    }
}

/// The sign-in the Snowflake connector reads from `connection`'s keys.
fn connector_sign_in(connection: &ConnectionConfig) -> Result<AuthConfig, String> {
    let ConnectionConfig::Snowflake {
        authenticator,
        password,
        passcode,
        passcode_in_password,
        client_request_mfa_token,
        token,
        private_key_file,
        private_key_file_pwd,
        private_key,
        private_key_passphrase,
        oauth_client_id,
        oauth_client_secret,
        oauth_redirect_uri,
        oauth_token_request_url,
        oauth_scope,
        workload_identity_provider,
        workload_identity_entra_resource,
        workload_identity_host,
        ..
    } = connection
    else {
        return Err(format!(
            "a {} connection is not a Snowflake one",
            connection.kind()
        ));
    };
    if let Some(file) = private_key_file {
        return Ok(AuthConfig::KeyPair {
            private_key_file: Some(file.clone()),
            private_key: None,
            passphrase: private_key_file_pwd.clone(),
        });
    }
    if let Some(key) = private_key {
        return Ok(AuthConfig::KeyPair {
            private_key_file: None,
            private_key: Some(key.clone()),
            passphrase: private_key_passphrase.clone(),
        });
    }
    let ways = format!(
        "sign in with password, private_key_file or private_key, or authenticator = \"{SNOWFLAKE_PASSWORD_MFA_AUTHENTICATOR}\", \"{SNOWFLAKE_PAT_AUTHENTICATOR}\", \"{SNOWFLAKE_OAUTH_TOKEN_AUTHENTICATOR}\", \"{SNOWFLAKE_CLIENT_CREDENTIALS_AUTHENTICATOR}\", \"{SNOWFLAKE_OAUTH_AUTHENTICATOR}\" or \"{SNOWFLAKE_WORKLOAD_IDENTITY_AUTHENTICATOR}\""
    );
    let with_password = |cache_mfa_token: bool, name: &str| {
        password
            .clone()
            .map(|password| AuthConfig::Password {
                password,
                passcode: passcode.clone(),
                passcode_in_password: *passcode_in_password,
                cache_mfa_token,
            })
            .ok_or_else(|| format!("{name} needs password; {ways}"))
    };
    let needs_token = |name: &str| format!("authenticator = \"{name}\" needs token");
    let lowered = authenticator.as_deref().map(str::to_lowercase);
    if let Some(other) = lowered
        .as_deref()
        .filter(|name| !SNOWFLAKE_AUTHENTICATORS.contains(name))
    {
        return Err(format!(
            "authenticator {other:?} is not one SQLLoad signs in with yet; {ways}"
        ));
    }
    match lowered.as_deref() {
        Some(SNOWFLAKE_KEY_PAIR_AUTHENTICATOR) => Err(format!(
            "authenticator = \"{SNOWFLAKE_KEY_PAIR_AUTHENTICATOR}\" needs private_key_file or private_key"
        )),
        Some(SNOWFLAKE_PAT_AUTHENTICATOR) => token
            .clone()
            .map(|token| AuthConfig::Pat { token })
            .ok_or_else(|| needs_token(SNOWFLAKE_PAT_AUTHENTICATOR)),
        Some(SNOWFLAKE_OAUTH_TOKEN_AUTHENTICATOR) => token
            .clone()
            .map(|token| AuthConfig::Oauth { token })
            .ok_or_else(|| needs_token(SNOWFLAKE_OAUTH_TOKEN_AUTHENTICATOR)),
        Some(SNOWFLAKE_CLIENT_CREDENTIALS_AUTHENTICATOR) => {
            match (oauth_client_id, oauth_client_secret) {
                (Some(client_id), Some(client_secret)) => Ok(AuthConfig::OauthClientCredentials {
                    client_id: client_id.clone(),
                    client_secret: client_secret.clone(),
                    token_request_url: oauth_token_request_url.clone(),
                    scope: oauth_scope.clone(),
                }),
                _ => Err(format!(
                    "authenticator = \"{SNOWFLAKE_CLIENT_CREDENTIALS_AUTHENTICATOR}\" needs oauth_client_id and oauth_client_secret"
                )),
            }
        }
        Some(SNOWFLAKE_OAUTH_AUTHENTICATOR) => Ok(AuthConfig::OauthAuthorizationCode {
            client_id: oauth_client_id.clone(),
            client_secret: oauth_client_secret.clone(),
            redirect_uri: oauth_redirect_uri.clone(),
        }),
        Some(SNOWFLAKE_WORKLOAD_IDENTITY_AUTHENTICATOR) => {
            let named = workload_identity_provider.as_deref().and_then(|name| {
                [
                    WorkloadProvider::Aws,
                    WorkloadProvider::Gcp,
                    WorkloadProvider::Azure,
                    WorkloadProvider::Oidc,
                ]
                .into_iter()
                .find(|provider| provider.name().eq_ignore_ascii_case(name))
            });
            let provider = match named {
                Some(provider) => provider,
                None => {
                    return Err(format!(
                        "authenticator = \"{SNOWFLAKE_WORKLOAD_IDENTITY_AUTHENTICATOR}\" needs workload_identity_provider = \"AWS\", \"GCP\", \"AZURE\" or \"OIDC\", not {workload_identity_provider:?}"
                    ));
                }
            };
            let token = token.clone().filter(|token| !token.expose().is_empty());
            if provider == WorkloadProvider::Oidc && token.is_none() {
                return Err("workload_identity_provider = \"OIDC\" needs token".to_owned());
            }
            Ok(AuthConfig::WorkloadIdentity {
                provider,
                token,
                entra_resource: workload_identity_entra_resource.clone(),
                host: workload_identity_host.clone(),
            })
        }
        None => with_password(false, "a connection naming no authenticator"),
        Some(SNOWFLAKE_PASSWORD_AUTHENTICATOR) => with_password(
            false,
            &format!("authenticator = \"{SNOWFLAKE_PASSWORD_AUTHENTICATOR}\""),
        ),
        Some(SNOWFLAKE_PASSWORD_MFA_AUTHENTICATOR) => with_password(
            client_request_mfa_token.unwrap_or(true),
            &format!("authenticator = \"{SNOWFLAKE_PASSWORD_MFA_AUTHENTICATOR}\""),
        ),
        Some(other) => Err(format!(
            "authenticator {other:?} is not one SQLLoad signs in with yet; {ways}"
        )),
    }
}
