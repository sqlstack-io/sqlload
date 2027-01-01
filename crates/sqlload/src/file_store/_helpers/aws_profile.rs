//! Keys from an AWS profile that needs more than static keys (SSO, `credential_process`, an assumed role), resolved as the AWS CLI does and kept until shortly before they expire.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_config::Region;
use aws_config::meta::region::ProvideRegion;
use aws_config::profile::{ProfileFileCredentialsProvider, ProfileFileRegionProvider};
use aws_config::provider_config::ProviderConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use aws_smithy_http_client::{Builder, Connector};
use object_store::CredentialProvider;
use object_store::aws::AwsCredential;

use crate::file_store::_helpers::aws_keys::{KeySource, environment_variable};
use crate::stage_api::models::AwsCredentials;
use sqlload_auth::auth::models::Secret;

/// How long before they expire keys an S3 client signs with are fetched again, so a request never signs with keys about to lapse.
pub(crate) const EARLY_REFRESH: Duration = Duration::from_secs(300);

/// How long keys handed once to a warehouse or DuckDB must still last; fewer left fetches fresh ones, which last the profile's full session.
pub(crate) const SNAPSHOT_LIFETIME: Duration = Duration::from_secs(1800);

/// How long one fetch may take, so a `credential_process` waiting for input can't hold every request for the profile.
const FETCH_LIMIT: Duration = Duration::from_secs(120);

/// The region AWS calls for a profile go to when neither `AWS_REGION`, the profile nor the connection names one, as S3 clients default.
const DEFAULT_REGION: &str = "us-east-1";

/// One profile's keys, shared by every client in the process.
pub(crate) struct ProfileKeys {
    profile: String,
    /// The config and credentials files the profile is read from.
    files: (Option<String>, Option<String>),
    /// The connection's region, for AWS calls when neither `AWS_REGION` nor the profile names one.
    region: Option<String>,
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

type SharedKey = (String, (Option<String>, Option<String>), Option<String>);

static SHARED: LazyLock<Mutex<HashMap<SharedKey, Arc<ProfileKeys>>>> =
    LazyLock::new(Mutex::default);

/// The shared [`ProfileKeys`] for `source` when it is a profile, with the connection's `region`; `None` for static keys or the rest of the chain.
pub(crate) fn profile_keys(source: &KeySource, region: Option<&str>) -> Option<Arc<ProfileKeys>> {
    let KeySource::Profile {
        path,
        profile,
        sso_profile,
        files,
    } = source
    else {
        return None;
    };
    let region = region.map(str::to_owned);
    let mut shared = SHARED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Some(Arc::clone(
        shared
            .entry((profile.clone(), files.clone(), region.clone()))
            .or_insert_with(|| {
                Arc::new(ProfileKeys {
                    profile: profile.clone(),
                    files: files.clone(),
                    region,
                    path: path.clone(),
                    sso_profile: sso_profile.clone(),
                    provider: tokio::sync::OnceCell::new(),
                    cached: tokio::sync::Mutex::new(None),
                })
            }),
    ))
}

/// Forget every profile's keys, so a command starts without keys or clients another command's runtime made, and keys a store refused are fetched again.
pub(crate) fn forget_profiles() {
    SHARED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}

impl ProfileKeys {
    /// The keys, fetched again when none are kept or the kept ones expire within `lifetime`; or why none could be had, never with a key in it.
    pub(crate) async fn keys(&self, lifetime: Duration) -> Result<AwsCredentials, String> {
        let mut cached = self.cached.lock().await;
        let fresh = |keys: &&Credentials| {
            keys.expiry()
                .is_none_or(|expiry| expiry > SystemTime::now() + lifetime)
        };
        if let Some(keys) = cached.as_ref().filter(fresh) {
            return Ok(aws_credentials(keys));
        }
        let provider = self
            .provider
            .get_or_init(|| provider(&self.profile, &self.files, self.region.as_deref()))
            .await;
        let keys = tokio::time::timeout(FETCH_LIMIT, provider.provide_credentials())
            .await
            .map_err(|_| {
                format!(
                    "no AWS keys for profile {} in {}: nothing came within {}s",
                    self.profile,
                    self.path,
                    FETCH_LIMIT.as_secs()
                )
            })?
            .map_err(|error| self.failure(&causes(&error)))?;
        let found = aws_credentials(&keys);
        *cached = Some(keys);
        Ok(found)
    }

    /// Why no keys came, with the `aws sso login` command when the profile's SSO login is missing or has expired.
    fn failure(&self, reason: &str) -> String {
        let sso_token = reason.contains("SSO token") || reason.contains("/.aws/sso/cache/");
        match (&self.sso_profile, sso_token) {
            (Some(sso), true) => format!(
                "no AWS keys for profile {} in {}: its SSO login is missing or has expired; run: aws sso login --profile {sso} ({reason})",
                self.profile, self.path
            ),
            (Some(_) | None, _) => format!(
                "no AWS keys for profile {} in {}: {reason}",
                self.profile, self.path
            ),
        }
    }
}

/// `profile`'s provider over `files` (config, credentials), with the region from `AWS_REGION`, else the profile, else the connection's `region`, else [`DEFAULT_REGION`]; it reaches AWS over rustls with ring, through the proxy `HTTPS_PROXY` names.
async fn provider(
    profile: &str,
    (config, credentials): &(Option<String>, Option<String>),
    region: Option<&str>,
) -> SharedCredentialsProvider {
    let http = Builder::new().build_with_connector_fn(|settings, components| {
        let mut connector = Connector::builder();
        connector.set_connector_settings(settings.cloned());
        if let Some(components) = components {
            connector.set_sleep_impl(components.sleep_impl());
        }
        connector
            .proxy_config(ProxyConfig::from_env())
            .tls_provider(Provider::Rustls(CryptoMode::Ring))
            .build()
    });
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
    let named = match environment_variable("AWS_REGION")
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
    let region = named.unwrap_or_else(|| Region::new(region.unwrap_or(DEFAULT_REGION).to_owned()));
    let provider_config = ProviderConfig::default()
        .with_http_client(http)
        .with_region(Some(region));
    SharedCredentialsProvider::new(
        ProfileFileCredentialsProvider::builder()
            .configure(&provider_config)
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
        let keys =
            self.keys(EARLY_REFRESH)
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
