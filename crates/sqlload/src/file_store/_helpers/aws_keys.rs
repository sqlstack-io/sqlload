//! Where SQLLoad's S3 clients get their keys: the environment, the AWS shared credentials file, an AWS profile, or the rest of the chain.

use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredentialProvider};

use crate::stage_api::models::AwsCredentials;
use sqlload_auth::auth::models::Secret;

/// What an S3 client tried before finding no keys.
const NO_KEYS: &str = "no AWS keys found: tried the connection's access_key_id, AWS_ACCESS_KEY_ID, the profile in ~/.aws/credentials and ~/.aws/config, web identity, and the container and instance roles";

/// Settings of a profile that give it keys, directly or through the AWS CLI's providers.
const KEY_SETTINGS: [&str; 6] = [
    "aws_access_key_id",
    "credential_process",
    "role_arn",
    "sso_session",
    "sso_start_url",
    "web_identity_token_file",
];

/// Where an S3 client's keys come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeySource {
    /// The connection's own `access_key_id` and `secret_access_key`, with its `session_token` when set.
    Connection { keys: AwsCredentials },
    /// `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with `AWS_SESSION_TOKEN` when set.
    Environment { keys: AwsCredentials },
    /// A profile of the shared credentials file.
    File {
        path: String,
        profile: String,
        keys: AwsCredentials,
    },
    /// A profile without keys in the shared credentials file, defined in the AWS config file (`AWS_CONFIG_FILE`, default `~/.aws/config`) or the credentials file, resolved as the AWS CLI does: SSO, `credential_process`, an assumed role.
    Profile {
        path: String,
        profile: String,
        /// The profile whose SSO login the keys need, itself or one its `source_profile` names.
        sso_profile: Option<String>,
        /// The config and credentials files that were read, which the keys are resolved from.
        files: (Option<String>, Option<String>),
    },
    /// None of them: web identity, then the instance or container role.
    Chain,
}

impl KeySource {
    /// Where the keys come from, for `sqlload debug`; never the keys themselves.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Connection { .. } => "the connection's access_key_id".to_owned(),
            Self::Environment { .. } => "AWS_ACCESS_KEY_ID in the environment".to_owned(),
            Self::File { path, profile, .. } | Self::Profile { path, profile, .. } => {
                format!("{path}, profile {profile}")
            }
            Self::Chain => "web identity or the instance or container role".to_owned(),
        }
    }

    /// The static keys chosen; `None` for a profile or the rest of the chain, which give keys only when asked.
    pub(crate) fn keys(self) -> Option<AwsCredentials> {
        match self {
            Self::Connection { keys } | Self::Environment { keys } | Self::File { keys, .. } => {
                Some(keys)
            }
            Self::Profile { .. } | Self::Chain => None,
        }
    }
}

/// Where keys for an S3 client come from, with `variable` reading the environment: the connection's own `keys`; else the environment's keys; else the shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, default `~/.aws/credentials`) under `profile` (a connection's), else `AWS_PROFILE`, else `default`; else that profile in the AWS config file (`AWS_CONFIG_FILE`, default `~/.aws/config`), or in the credentials file without static keys, when it sets one of [`KEY_SETTINGS`]; else the rest of the chain. A profile that is named but gives no keys in either file fails rather than falling through.
pub(crate) fn key_source(
    (profile, keys): (Option<&str>, Option<&AwsCredentials>),
    variable: &dyn Fn(&str) -> Option<String>,
) -> Result<KeySource, String> {
    if let Some(keys) = keys {
        return Ok(KeySource::Connection { keys: keys.clone() });
    }
    if let (Some(key_id), Some(secret)) = (
        variable("AWS_ACCESS_KEY_ID"),
        variable("AWS_SECRET_ACCESS_KEY"),
    ) {
        return Ok(KeySource::Environment {
            keys: AwsCredentials {
                key_id,
                secret: Secret(secret),
                session_token: variable("AWS_SESSION_TOKEN").map(Secret),
            },
        });
    }
    let named = profile
        .map(str::to_owned)
        .or_else(|| variable("AWS_PROFILE"));
    let profile = named.clone().unwrap_or_else(|| "default".to_owned());
    let home = |file: &str| variable("HOME").map(|home| format!("{home}/.aws/{file}"));
    let credentials_path = variable("AWS_SHARED_CREDENTIALS_FILE").or_else(|| home("credentials"));
    let config_path = variable("AWS_CONFIG_FILE").or_else(|| home("config"));
    let read = |path: Option<&str>| match (aws_file(path), &named) {
        (Err(_), None) => Ok(None),
        (found, _) => found,
    };
    let credentials_text = read(credentials_path.as_deref())?;
    if let (Some(path), Some(keys)) = (
        &credentials_path,
        credentials_text
            .as_deref()
            .and_then(|text| profile_credentials(text, &profile)),
    ) {
        return Ok(KeySource::File {
            path: path.clone(),
            profile,
            keys,
        });
    }
    let config_text = read(config_path.as_deref())?;
    let in_config = config_text
        .as_deref()
        .and_then(|text| config_section(text, &profile))
        .is_some_and(|lines| gives_keys(&lines));
    let in_credentials = credentials_text
        .as_deref()
        .and_then(|text| section(text, &profile))
        .is_some_and(|lines| gives_keys(&lines));
    let found = match (in_config, in_credentials) {
        (true, _) => config_path.clone(),
        (false, true) => credentials_path.clone(),
        (false, false) => None,
    };
    let Some(path) = found else {
        return match named {
            Some(_) => Err(format!(
                "AWS profile {profile} has no keys, SSO, credential_process or role_arn in {} or {}",
                credentials_path.as_deref().unwrap_or(
                    "a shared credentials file (set AWS_SHARED_CREDENTIALS_FILE or HOME)"
                ),
                config_path
                    .as_deref()
                    .unwrap_or("an AWS config file (set AWS_CONFIG_FILE or HOME)"),
            )),
            None => Ok(KeySource::Chain),
        };
    };
    let sso_profile = sso_profile(config_text.as_deref().unwrap_or_default(), &profile);
    Ok(KeySource::Profile {
        path,
        profile,
        sso_profile,
        files: (
            config_path.filter(|_| config_text.is_some()),
            credentials_path.filter(|_| credentials_text.is_some()),
        ),
    })
}

/// The lines of `[name]` in an INI-style AWS file, or `None` when it has no such section.
fn section<'a>(text: &'a str, name: &str) -> Option<Vec<&'a str>> {
    let mut found: Option<Vec<&str>> = None;
    let mut inside = false;
    for line in text.lines().map(str::trim) {
        if let Some(header) = line
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            inside = header.split_whitespace().collect::<Vec<_>>().join(" ") == name;
            if inside {
                found.get_or_insert_with(Vec::new);
            }
            continue;
        }
        if let (true, Some(lines)) = (inside, found.as_mut()) {
            lines.push(line);
        }
    }
    found
}

/// The lines of `profile`'s section in an AWS config file: `[profile NAME]`, or `[default]` for the default profile.
fn config_section<'a>(text: &'a str, profile: &str) -> Option<Vec<&'a str>> {
    let named = section(text, &format!("profile {profile}"));
    match profile {
        "default" => named.or_else(|| section(text, "default")),
        _ => named,
    }
}

/// Whether a profile's `lines` set any of [`KEY_SETTINGS`]; a profile with only a region gives no keys, so the chain goes on.
fn gives_keys(lines: &[&str]) -> bool {
    KEY_SETTINGS
        .iter()
        .any(|name| setting(lines, name).is_some())
}

/// `name`'s value among a section's `lines`.
fn setting<'a>(lines: &[&'a str], name: &str) -> Option<&'a str> {
    for line in lines {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() == name && !value.trim().is_empty() {
            return Some(value.trim());
        }
    }
    None
}

/// The text of the AWS file at `path`, `None` when there is no such file; or why it can't be read, which fails a named profile and leaves an unnamed one to the chain.
fn aws_file(path: Option<&str>) -> Result<Option<String>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("cannot read {path} for AWS keys: {error}")),
    }
}

/// The profile whose SSO login `profile` needs in the AWS config file `text`: itself when it has `sso_session` or `sso_start_url`, else the first such along its `source_profile` links.
fn sso_profile(text: &str, profile: &str) -> Option<String> {
    let mut current = profile.to_owned();
    for _ in 0..8 {
        let lines = config_section(text, &current)?;
        if setting(&lines, "sso_session").is_some() || setting(&lines, "sso_start_url").is_some() {
            return Some(current);
        }
        current = setting(&lines, "source_profile")?.to_owned();
    }
    None
}

/// The keys of `[profile]` in an AWS shared credentials file.
pub(crate) fn profile_credentials(text: &str, profile: &str) -> Option<AwsCredentials> {
    let mut in_profile = false;
    let mut key_id: Option<String> = None;
    let mut secret: Option<String> = None;
    let mut session_token: Option<String> = None;
    for line in text.lines().map(str::trim) {
        if let Some(section) = line
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            in_profile = section.trim() == profile;
            continue;
        }
        let Some((name, value)) = line.split_once('=').filter(|_| in_profile) else {
            continue;
        };
        let value = Some(value.trim().to_owned()).filter(|value| !value.is_empty());
        match name.trim() {
            "aws_access_key_id" => key_id = value,
            "aws_secret_access_key" => secret = value,
            "aws_session_token" => session_token = value,
            _ => {}
        }
    }
    Some(AwsCredentials {
        key_id: key_id?,
        secret: Secret(secret?),
        session_token: session_token.map(Secret),
    })
}

/// An S3 client builder with the `AWS_*` settings among `variables` except keys and session tokens (empty values skipped), and `keys` when the chain chose static ones; without them the client goes on to web identity or the instance or container role, so a leftover or partial key in the environment never reaches a request.
pub(crate) fn keyed_builder(
    variables: impl IntoIterator<Item = (String, String)>,
    keys: Option<AwsCredentials>,
) -> AmazonS3Builder {
    let mut builder = AmazonS3Builder::new();
    for (name, value) in variables {
        if !name.starts_with("AWS_") || value.is_empty() {
            continue;
        }
        match name.to_ascii_lowercase().parse::<AmazonS3ConfigKey>() {
            Ok(
                AmazonS3ConfigKey::AccessKeyId
                | AmazonS3ConfigKey::SecretAccessKey
                | AmazonS3ConfigKey::Token,
            )
            | Err(_) => {}
            Ok(key) => builder = builder.with_config(key, value),
        }
    }
    let Some(keys) = keys else {
        return builder;
    };
    builder = builder
        .with_access_key_id(keys.key_id)
        .with_secret_access_key(keys.secret.0);
    match keys.session_token {
        Some(token) => builder.with_token(token.0),
        None => builder,
    }
}

/// `source`'s keys as they are now, lasting at least the snapshot lifetime, for a warehouse or DuckDB that takes one set per load; `region` is the connection's.
#[cfg(feature = "aws-profiles")]
pub(crate) async fn profile_snapshot(
    source: &KeySource,
    region: Option<&str>,
) -> Result<AwsCredentials, String> {
    use crate::file_store::_helpers::aws_profile::{SNAPSHOT_LIFETIME, profile_keys};
    match profile_keys(source, region) {
        Some(keys) => keys.keys(SNAPSHOT_LIFETIME).await,
        None => Err(format!("{} has no keys to fetch", source.describe())),
    }
}

/// Why `source`'s keys can't be had in a build without the `aws-profiles` feature.
#[cfg(not(feature = "aws-profiles"))]
pub(crate) async fn profile_snapshot(
    source: &KeySource,
    _region: Option<&str>,
) -> Result<AwsCredentials, String> {
    Err(without_profiles(source))
}

/// For a profile, a provider an S3 client asks for keys before each request, which fetches them again as they expire; `region` is the connection's. `None` for static keys or the rest of the chain.
#[cfg(feature = "aws-profiles")]
pub(crate) fn refreshing_provider(
    source: &KeySource,
    region: Option<&str>,
) -> Result<Option<AwsCredentialProvider>, String> {
    Ok(
        crate::file_store::_helpers::aws_profile::profile_keys(source, region)
            .map(|keys| keys as AwsCredentialProvider),
    )
}

/// Without the `aws-profiles` feature, no provider, or why a profile can't be used.
#[cfg(not(feature = "aws-profiles"))]
pub(crate) fn refreshing_provider(
    source: &KeySource,
    _region: Option<&str>,
) -> Result<Option<AwsCredentialProvider>, String> {
    match source {
        KeySource::Profile { .. } => Err(without_profiles(source)),
        KeySource::Connection { .. }
        | KeySource::Environment { .. }
        | KeySource::File { .. }
        | KeySource::Chain => Ok(None),
    }
}

/// Forget the keys fetched for profiles, as a command starts and when a store refuses them.
#[cfg(feature = "aws-profiles")]
pub(crate) fn forget_profiles() {
    crate::file_store::_helpers::aws_profile::forget_profiles();
}

/// Without the `aws-profiles` feature no profile keys are kept.
#[cfg(not(feature = "aws-profiles"))]
pub(crate) fn forget_profiles() {}

/// Why a profile without static keys is refused by a build without the `aws-profiles` feature.
#[cfg(not(feature = "aws-profiles"))]
fn without_profiles(source: &KeySource) -> String {
    format!(
        "{} has no aws_access_key_id and aws_secret_access_key, and this build of SQLLoad reads only those: SSO, credential_process and assumed roles need its aws-profiles feature",
        source.describe()
    )
}

/// The client's own chain (web identity, the container role, the instance role), naming what was tried when it gives no keys.
#[derive(Debug)]
pub(crate) struct NamedChain(pub(crate) AwsCredentialProvider);

#[async_trait::async_trait]
impl object_store::CredentialProvider for NamedChain {
    type Credential = object_store::aws::AwsCredential;

    async fn get_credential(&self) -> object_store::Result<std::sync::Arc<Self::Credential>> {
        self.0
            .get_credential()
            .await
            .map_err(|error| object_store::Error::Generic {
                store: "S3",
                source: format!("{NO_KEYS} ({error})").into(),
            })
    }
}

/// `name`'s value in the process environment, when set and not empty.
pub(crate) fn environment_variable(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Some(value),
        Ok(_) | Err(std::env::VarError::NotPresent | std::env::VarError::NotUnicode(_)) => None,
    }
}
