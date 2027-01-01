//! Keys from an AWS profile that needs more than static keys, or from the rest of the AWS chain, resolved as the AWS CLI does and kept until shortly before they expire.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_config::Region;
use aws_config::default_provider::credentials::DefaultCredentialsChain;
use aws_config::meta::region::ProvideRegion;
use aws_config::profile::{ProfileFileCredentialsProvider, ProfileFileRegionProvider};
use aws_config::provider_config::ProviderConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use object_store::CredentialProvider;
use object_store::aws::AwsCredential;

use crate::file_store::_helpers::aws_keys::{KeySource, environment_variable};
use crate::stage_api::models::AwsCredentials;
use sqlload_auth::auth::models::Secret;

/// How long before they expire keys are fetched again, so a request never signs with keys about to lapse.
const EARLY_REFRESH: Duration = Duration::from_secs(300);

/// One profile's keys, or the chain's, shared by every client in the process.
pub(crate) struct ProfileKeys {
    /// The profile, or `None` for the rest of the chain.
    profile: Option<String>,
    /// The config and credentials files the profile is read from.
    files: (Option<String>, Option<String>),
    /// Where the profile is, for errors.
    path: String,
    sso_profile: Option<String>,
    provider: tokio::sync::OnceCell<SharedCredentialsProvider>,
    cached: tokio::sync::Mutex<Option<Credentials>>,
}

impl std::fmt::Debug for ProfileKeys {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProfileKeys")
            .field("profile", &self.profile)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

type Shared = HashMap<(Option<String>, (Option<String>, Option<String>)), Arc<ProfileKeys>>;

static SHARED: LazyLock<Mutex<Shared>> = LazyLock::new(Mutex::default);

/// The shared [`ProfileKeys`] for `source` when it is a profile or the rest of the chain; `None` for static keys.
pub(crate) fn profile_keys(source: &KeySource) -> Option<Arc<ProfileKeys>> {
    let (profile, path, sso_profile, files) = match source {
        KeySource::Profile {
            path,
            profile,
            sso_profile,
            files,
        } => (
            Some(profile.clone()),
            path.clone(),
            sso_profile.clone(),
            files.clone(),
        ),
        KeySource::Chain => (None, String::new(), None, (None, None)),
        KeySource::Connection { .. } | KeySource::Environment { .. } | KeySource::File { .. } => {
            return None;
        }
    };
    let mut shared = SHARED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Some(Arc::clone(
        shared
            .entry((profile.clone(), files.clone()))
            .or_insert_with(|| {
                Arc::new(ProfileKeys {
                    profile,
                    files,
                    path,
                    sso_profile,
                    provider: tokio::sync::OnceCell::new(),
                    cached: tokio::sync::Mutex::new(None),
                })
            }),
    ))
}

impl ProfileKeys {
    /// The keys, fetched again when none are kept or the kept ones expire within [`EARLY_REFRESH`]; or why none could be had, never with a key in it.
    pub(crate) async fn keys(&self) -> Result<AwsCredentials, String> {
        let mut cached = self.cached.lock().await;
        let fresh = |keys: &&Credentials| {
            keys.expiry()
                .is_none_or(|expiry| expiry > SystemTime::now() + EARLY_REFRESH)
        };
        if let Some(keys) = cached.as_ref().filter(fresh) {
            return Ok(aws_credentials(keys));
        }
        let provider = self
            .provider
            .get_or_init(|| provider(self.profile.as_deref(), &self.files))
            .await;
        let keys = provider
            .provide_credentials()
            .await
            .map_err(|error| self.failure(&causes(&error)))?;
        let found = aws_credentials(&keys);
        *cached = Some(keys);
        Ok(found)
    }

    /// Why no keys came, with what to do: the `aws sso login` command for a profile signed in with SSO, else what was tried.
    fn failure(&self, reason: &str) -> String {
        match (&self.profile, &self.sso_profile) {
            (Some(profile), Some(sso)) => format!(
                "no AWS keys for profile {profile} in {}: its SSO login is missing or has expired; run: aws sso login --profile {sso} ({reason})",
                self.path
            ),
            (Some(profile), None) => format!(
                "no AWS keys for profile {profile} in {}: {reason}",
                self.path
            ),
            (None, _) => format!(
                "no AWS keys found: tried the connection's keys, AWS_ACCESS_KEY_ID, the default profile of ~/.aws/credentials and ~/.aws/config, web identity, and the container and instance roles ({reason})"
            ),
        }
    }
}

/// For `profile`, its provider over `files` (config, credentials) with the region from `AWS_REGION` or the profile, as the AWS CLI picks it; else the AWS CLI's whole chain. Both reach AWS over rustls with ring.
async fn provider(
    profile: Option<&str>,
    (config, credentials): &(Option<String>, Option<String>),
) -> SharedCredentialsProvider {
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(Provider::Rustls(CryptoMode::Ring))
        .build_https();
    let provider_config = ProviderConfig::default().with_http_client(http);
    let Some(profile) = profile else {
        return SharedCredentialsProvider::new(
            DefaultCredentialsChain::builder()
                .configure(provider_config)
                .build()
                .await,
        );
    };
    let mut files = EnvConfigFiles::builder();
    for (kind, path) in [
        (EnvConfigFileKind::Config, config),
        (EnvConfigFileKind::Credentials, credentials),
    ] {
        if let Some(path) = path {
            files = files.with_file(kind, path);
        }
    }
    let files = files.build();
    let region = match environment_variable("AWS_REGION")
        .or_else(|| environment_variable("AWS_DEFAULT_REGION"))
    {
        Some(region) => Some(Region::new(region)),
        None => {
            ProfileFileRegionProvider::builder()
                .profile_files(files.clone())
                .profile_name(profile)
                .build()
                .region()
                .await
        }
    };
    SharedCredentialsProvider::new(
        ProfileFileCredentialsProvider::builder()
            .configure(&provider_config.with_region(region))
            .profile_files(files)
            .profile_name(profile)
            .build(),
    )
}

/// `error` and its sources as text, each once, without the debug dump `aws-config` adds to its errors' context.
fn causes(error: &(dyn std::error::Error + 'static)) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut current = Some(error);
    while let Some(cause) = current {
        let text = cause.to_string();
        if !text.is_empty() && !parts.iter().any(|part| part.contains(&text)) {
            parts.push(text);
        }
        current = cause.source();
    }
    parts.join(": ")
}

fn aws_credentials(keys: &Credentials) -> AwsCredentials {
    AwsCredentials {
        key_id: keys.access_key_id().to_owned(),
        secret: Secret(keys.secret_access_key().to_owned()),
        session_token: keys.session_token().map(|token| Secret(token.to_owned())),
    }
}

#[async_trait]
impl CredentialProvider for ProfileKeys {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let keys = self
            .keys()
            .await
            .map_err(|reason| object_store::Error::Generic {
                store: "S3",
                source: reason.into(),
            })?;
        Ok(Arc::new(AwsCredential {
            key_id: keys.key_id,
            secret_key: keys.secret.0,
            token: keys.session_token.map(|token| token.0),
        }))
    }
}
