//! Snowflake OAuth sign-ins shared by every connection of a run that signs in through the same OAuth client, so a browser sign-in happens once a run even when nothing is cached.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use sha2::{Digest, Sha256};

use crate::auth::constants::LOCAL_APPLICATION;
use crate::auth::main::account_url::account_url;
use crate::auth::models::{AuthConfig, OauthState, SnowflakeConfig};

/// An OAuth client's tokens, and the Snowflake user they signed in as once known.
pub(crate) type SharedOauth = (
    Arc<tokio::sync::Mutex<OauthState>>,
    Arc<Mutex<Option<String>>>,
);

/// Every OAuth client's sign-in in this run, in memory only, by [`oauth_client_key`]; emptied when a command starts.
pub(crate) static SHARED_OAUTH: LazyLock<Mutex<HashMap<String, SharedOauth>>> =
    LazyLock::new(Mutex::default);

/// The sign-in every authenticator of `destination`'s OAuth client shares in this run: a new one the first time.
pub(crate) fn shared_oauth(destination: &SnowflakeConfig) -> SharedOauth {
    let mut shared = SHARED_OAUTH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    shared
        .entry(oauth_client_key(destination))
        .or_default()
        .clone()
}

/// What tells `destination`'s OAuth sign-in apart: its account, client, a digest of its client secret, redirect URI, user and role, names compared as Snowflake compares them.
pub(crate) fn oauth_client_key(destination: &SnowflakeConfig) -> String {
    let (client_id, client_secret, redirect_uri) = match &destination.auth {
        AuthConfig::OauthAuthorizationCode {
            client_id,
            client_secret,
            redirect_uri,
        } => (
            client_id.as_deref().unwrap_or(LOCAL_APPLICATION),
            client_secret
                .as_ref()
                .map(|secret| hex::encode(Sha256::digest(secret.expose().as_bytes())))
                .unwrap_or_default(),
            redirect_uri.as_deref().unwrap_or_default(),
        ),
        _ => (LOCAL_APPLICATION, String::new(), ""),
    };
    format!(
        "{} {client_id} {client_secret} {redirect_uri} {} {}",
        account_url(destination),
        destination.user.to_ascii_uppercase(),
        destination
            .role
            .as_deref()
            .unwrap_or_default()
            .to_ascii_uppercase()
    )
}
