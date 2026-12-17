use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::auth::_helpers::client_credentials::{checked_token_url, client_credentials_token};
use crate::auth::_helpers::jwt::{KeyPair, KeySource, read_key_pair, sign_jwt};
use crate::auth::_helpers::oauth::{fresh_access_token, now_secs};
use crate::auth::_helpers::password::password_fields;
use crate::auth::_helpers::sign_in::{SignInIo, terminal_io};
use crate::auth::_helpers::sso::sso_fields;
use crate::auth::_helpers::token_cache::{read_entry, token_cache_file, write_entry};
use crate::auth::constants::{
    CACHED_LOGIN_TOKEN_LIFETIME_SECS, ID_TOKEN_CACHE_KEY, ID_TOKEN_FIELD, JWT_LIFETIME_SECS,
    JWT_REFRESH_MARGIN_SECS, KEYPAIR_JWT, LOCAL_APPLICATION, MFA_TOKEN_CACHE_KEY, MFA_TOKEN_FIELD,
    OAUTH, PASSWORD_HAS_NO_BEARER, PROGRAMMATIC_ACCESS_TOKEN, ROLE_SCOPE_PREFIX, SNOWFLAKE_JWT,
    TOKEN_CACHE_FILE,
};
use crate::auth::main::account_url::account_url;
use crate::auth::main::say::say;
use crate::clock::main::now_ms::now_ms;
use crate::http::errors::ApiError;
use crate::http::main::http_client::build_http_client;
use crate::http::models::ConnectionCounter;
use crate::snowflake_session::constants::ID_TOKEN_INVALID;
use serde_json::{Map, Value, json};

/// A credential that never appears in logs or debug output.
#[derive(Clone, PartialEq, Eq, serde::Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct Secret(pub String);

impl Secret {
    /// The secret value, for sending to the service that issued it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("<redacted>")
    }
}

/// A bearer token and the `X-Snowflake-Authorization-Token-Type` it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bearer {
    pub token: String,
    pub token_type: &'static str,
}

/// A password sign-in, with the Duo MFA the user's account may need, and where an MFA token Snowflake returns is cached when `mfa_cache` is set.
#[derive(Debug, Clone)]
pub struct PasswordLogin {
    pub password: Secret,
    /// A Duo passcode sent with the password.
    pub passcode: Option<Secret>,
    /// The passcode is the end of `password`.
    pub passcode_in_password: bool,
    /// The cache file and the key the MFA token is kept under, so later sign-ins skip the push.
    pub mfa_cache: Option<(PathBuf, String)>,
}

/// A Snowflake OAuth client that signs a user in through the browser, and where its tokens are cached.
#[derive(Debug, Clone)]
pub struct OauthClient {
    pub account_url: String,
    pub client_id: String,
    /// Sent with token requests; `None` for a public client such as `LOCAL_APPLICATION`.
    pub client_secret: Option<Secret>,
    /// The redirect URI a custom integration registered, on `http://127.0.0.1`; `None` takes a free port.
    pub redirect_uri: Option<String>,
    pub user: String,
    pub role: Option<String>,
    pub cache_file: PathBuf,
    pub http: reqwest::Client,
}

/// An OAuth client that gets access tokens with its own credentials, from an identity provider's token endpoint.
#[derive(Debug, Clone)]
pub struct ClientCredentials {
    pub token_url: String,
    pub client_id: String,
    pub client_secret: Secret,
    /// The scope asked for; none when `None`.
    pub scope: Option<String>,
    pub http: reqwest::Client,
}

/// A Google user who consents in the browser to an installed app's OAuth client: the client, a refresh token the connection gives (for unattended runs) or the one cached at consent, and Google's endpoints.
#[derive(Debug, Clone)]
pub struct GoogleUser {
    pub client_id: String,
    pub client_secret: Secret,
    /// The connection's `refresh_token`; when unset, the one cached under `cache_key`, or a new consent's.
    pub refresh_token: Option<Secret>,
    /// The one scope consent asks for.
    pub scope: String,
    /// The connection, as messages and the cache name it.
    pub connection: String,
    pub authorize_url: String,
    pub token_url: String,
    pub cache_file: std::path::PathBuf,
}

/// A browser sign-in's tokens in one run, and why signing in failed, after which the run asks nobody again.
#[derive(Debug, Default)]
pub struct OauthState {
    pub tokens: Option<OauthTokens>,
    pub failure: Option<String>,
}

/// An access token with when to renew it, and the refresh token that renews it with when that expires (Unix seconds).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OauthTokens {
    pub access_token: Secret,
    pub renew_after: u64,
    pub refresh_token: Option<Secret>,
    pub refresh_expires_at: Option<u64>,
}

/// One cached sign-in, as the token cache file holds it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct CachedTokens {
    pub(crate) access_token: String,
    pub(crate) renew_after: u64,
    pub(crate) refresh_token: Option<String>,
    pub(crate) refresh_expires_at: Option<u64>,
}

#[derive(Debug)]
enum Method {
    /// A token Snowflake takes as it is, with its token type: a programmatic access token, or an OAuth access token obtained elsewhere.
    Token(Secret, &'static str),
    KeyPair {
        key: Box<KeyPair>,
        cached: Mutex<Option<(Secret, u64)>>,
    },
    Oauth {
        client: Box<OauthClient>,
        tokens: tokio::sync::Mutex<OauthState>,
    },
    ClientCredentials {
        client: Box<ClientCredentials>,
        cached: tokio::sync::Mutex<Option<(Secret, u64)>>,
    },
    /// Signs in only over the driver protocol's login request, so it has no bearer token.
    Password(Box<PasswordLogin>),
    /// Single sign-on, also only over the login request.
    Sso(Box<SsoLogin>),
}

/// Single sign-on through the driver login: in the browser, or with a password at Okta.
#[derive(Debug)]
pub(crate) struct SsoLogin {
    pub(crate) kind: SsoKind,
    pub(crate) account_url: String,
    pub(crate) user: String,
    /// The cache file and key a browser sign-in's ID token is kept under, so later runs skip the browser.
    pub(crate) id_token_cache: Option<(PathBuf, String)>,
    /// Set when the person declined, in the browser, to keep the ID token; that sign-in's token is then not cached.
    pub(crate) cache_declined: AtomicBool,
    pub(crate) http: reqwest::Client,
    pub(crate) io: SignInIo,
}

#[derive(Debug)]
pub(crate) enum SsoKind {
    Browser,
    /// The Okta address the connection names as its authenticator, and the user's Okta password.
    Okta {
        url: String,
        password: Secret,
    },
}

/// Produces bearer and login tokens from a programmatic access token, a key pair, a browser sign-in, an OAuth token, or OAuth client credentials.
#[derive(Debug)]
pub struct Authenticator {
    qualified_user: String,
    method: Method,
}

impl Authenticator {
    pub fn from_config(destination: &SnowflakeConfig) -> Result<Self, ApiError> {
        let account = destination
            .account
            .split('.')
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        let qualified_user = format!("{account}.{}", destination.user.to_ascii_uppercase());
        let method = match &destination.auth {
            AuthConfig::Pat { token } => Method::Token(token.clone(), PROGRAMMATIC_ACCESS_TOKEN),
            AuthConfig::Oauth { token } => Method::Token(token.clone(), OAUTH),
            AuthConfig::KeyPair {
                private_key_file,
                private_key,
                passphrase,
            } => {
                let source = match (private_key_file, private_key) {
                    (Some(file), None) => KeySource::File(file),
                    (None, Some(key)) => KeySource::Inline(key.expose()),
                    _ => {
                        return Err(ApiError::Auth(
                            "a key pair needs exactly one of private_key_file and private_key"
                                .to_owned(),
                        ));
                    }
                };
                Method::KeyPair {
                    key: Box::new(
                        read_key_pair(&source, passphrase.as_ref().map(Secret::expose))
                            .map_err(ApiError::Auth)?,
                    ),
                    cached: Mutex::new(None),
                }
            }
            AuthConfig::OauthClientCredentials {
                client_id,
                client_secret,
                token_request_url,
                scope,
            } => Method::ClientCredentials {
                client: Box::new(ClientCredentials {
                    token_url: checked_token_url(token_request_url.clone().unwrap_or_else(
                        || format!("{}/oauth/token-request", account_url(destination)),
                    ))?,
                    client_id: client_id.clone(),
                    client_secret: client_secret.clone(),
                    scope: scope.clone().filter(|scope| !scope.is_empty()).or_else(|| {
                        destination
                            .role
                            .as_ref()
                            .map(|role| format!("{ROLE_SCOPE_PREFIX}{role}"))
                    }),
                    http: build_http_client(&ConnectionCounter::default())?,
                }),
                cached: tokio::sync::Mutex::new(None),
            },
            AuthConfig::Password {
                password,
                passcode,
                passcode_in_password,
                cache_mfa_token,
            } => Method::Password(Box::new(PasswordLogin {
                password: password.clone(),
                passcode: passcode.clone(),
                passcode_in_password: *passcode_in_password,
                mfa_cache: match cache_mfa_token {
                    false => None,
                    true => Some((
                        token_cache_file(TOKEN_CACHE_FILE).ok_or_else(|| {
                            ApiError::Auth(
                                "no folder to cache the MFA token in: set XDG_CACHE_HOME or HOME"
                                    .to_owned(),
                            )
                        })?,
                        format!(
                            "{} {} {MFA_TOKEN_CACHE_KEY}",
                            account_url(destination),
                            destination.user.to_ascii_uppercase()
                        ),
                    )),
                },
            })),
            AuthConfig::ExternalBrowser { cache_id_token } => Method::Sso(Box::new(SsoLogin {
                kind: SsoKind::Browser,
                account_url: account_url(destination),
                user: destination.user.clone(),
                id_token_cache: match cache_id_token {
                    false => None,
                    true => Some((
                        token_cache_file(TOKEN_CACHE_FILE).ok_or_else(|| {
                            ApiError::Auth(
                                "no folder to cache the ID token in: set XDG_CACHE_HOME or HOME"
                                    .to_owned(),
                            )
                        })?,
                        format!(
                            "{} {} {ID_TOKEN_CACHE_KEY}",
                            account_url(destination),
                            destination.user.to_ascii_uppercase()
                        ),
                    )),
                },
                cache_declined: AtomicBool::new(false),
                http: build_http_client(&ConnectionCounter::default())?,
                io: terminal_io(),
            })),
            AuthConfig::Okta { url, password } => Method::Sso(Box::new(SsoLogin {
                kind: SsoKind::Okta {
                    url: url.clone(),
                    password: password.clone(),
                },
                account_url: account_url(destination),
                user: destination.user.clone(),
                id_token_cache: None,
                cache_declined: AtomicBool::new(false),
                http: build_http_client(&ConnectionCounter::default())?,
                io: terminal_io(),
            })),
            AuthConfig::OauthAuthorizationCode {
                client_id,
                client_secret,
                redirect_uri,
            } => Method::Oauth {
                client: Box::new(OauthClient {
                    account_url: account_url(destination),
                    client_id: client_id
                        .clone()
                        .unwrap_or_else(|| LOCAL_APPLICATION.to_owned()),
                    client_secret: client_secret.clone(),
                    redirect_uri: redirect_uri.clone(),
                    user: destination.user.clone(),
                    role: destination.role.clone(),
                    cache_file: token_cache_file(TOKEN_CACHE_FILE).ok_or_else(|| {
                        ApiError::Auth(
                            "no folder to cache the Snowflake sign-in in: set XDG_CACHE_HOME or HOME"
                                .to_owned(),
                        )
                    })?,
                    http: build_http_client(&ConnectionCounter::default())?,
                }),
                tokens: tokio::sync::Mutex::new(OauthState::default()),
            },
        };
        Ok(Self {
            qualified_user,
            method,
        })
    }

    /// False for a sign-in that works only over a driver session, so Snowflake's REST APIs can't be used.
    pub fn has_bearer(&self) -> bool {
        !matches!(self.method, Method::Password(_) | Method::Sso(_))
    }

    /// True when a key pair is configured; Snowpipe `insertFiles` accepts only key-pair JWTs.
    pub fn uses_key_pair(&self) -> bool {
        matches!(self.method, Method::KeyPair { .. })
    }

    /// The bearer token for REST endpoints; a browser sign-in signs in or refreshes first when its token is missing or old.
    pub async fn bearer(&self) -> Result<Bearer, ApiError> {
        match &self.method {
            Method::Token(token, kind) => Ok(Bearer {
                token: token.expose().to_owned(),
                token_type: kind,
            }),
            Method::KeyPair { key, cached } => Ok(Bearer {
                token: self.cached_jwt(key, cached)?,
                token_type: KEYPAIR_JWT,
            }),
            Method::Oauth { client, tokens } => Ok(Bearer {
                token: fresh_access_token(client, tokens, &terminal_io()).await?,
                token_type: OAUTH,
            }),
            Method::ClientCredentials { client, cached } => Ok(Bearer {
                token: client_credentials_token(client, cached).await?,
                token_type: OAUTH,
            }),
            Method::Password(_) | Method::Sso(_) => {
                Err(ApiError::Auth(PASSWORD_HAS_NO_BEARER.to_owned()))
            }
        }
    }

    /// The sign-in fields of a driver-protocol login's `data`.
    pub async fn login_fields(
        &self,
        base: &Map<String, Value>,
    ) -> Result<Map<String, Value>, ApiError> {
        let token = |authenticator: &str, token: String| {
            Map::from_iter([
                ("AUTHENTICATOR".to_owned(), json!(authenticator)),
                ("TOKEN".to_owned(), json!(token)),
            ])
        };
        match &self.method {
            Method::Token(secret, kind) => Ok(token(kind, secret.expose().to_owned())),
            Method::KeyPair { key, cached } => {
                Ok(token(SNOWFLAKE_JWT, self.cached_jwt(key, cached)?))
            }
            Method::Oauth { client, tokens } => Ok(token(
                OAUTH,
                fresh_access_token(client, tokens, &terminal_io()).await?,
            )),
            Method::ClientCredentials { client, cached } => Ok(token(
                OAUTH,
                client_credentials_token(client, cached).await?,
            )),
            Method::Password(login) => Ok(password_fields(login, now_secs())),
            Method::Sso(login) => sso_fields(login, base).await,
        }
    }

    /// Where this sign-in caches the token a successful login returns, and the response field that holds it: a password's MFA token, a browser sign-in's ID token.
    fn login_cache(&self) -> Option<(&PathBuf, &String, &'static str)> {
        match &self.method {
            Method::Password(login) => login
                .mfa_cache
                .as_ref()
                .map(|(file, key)| (file, key, MFA_TOKEN_FIELD)),
            Method::Sso(login) => login
                .id_token_cache
                .as_ref()
                .filter(|_| !login.cache_declined.load(Ordering::Relaxed))
                .map(|(file, key)| (file, key, ID_TOKEN_FIELD)),
            _ => None,
        }
    }

    /// Keep what a successful login's `data` returned for later sign-ins: the MFA or ID token, when the sign-in caches it.
    pub fn remember_login(&self, data: &Value) {
        if let Some((file, key, field)) = self.login_cache()
            && let Some(token) = data[field].as_str()
        {
            let tokens = OauthTokens {
                access_token: Secret(token.to_owned()),
                renew_after: now_secs() + CACHED_LOGIN_TOKEN_LIFETIME_SECS,
                refresh_token: None,
                refresh_expires_at: None,
            };
            if let Err(error) = write_entry(file, key, &tokens) {
                say(&format!(
                    "warning: cannot cache the sign-in token in {}: {error}",
                    file.display()
                ));
            }
        }
    }

    /// Forget what `remember_login` kept, after a login that may have sent it failed with Snowflake's error `code`: any failure for a password's MFA token, and only Snowflake refusing it (`390195`) for an ID token, as the connector does.
    pub fn forget_login(&self, code: &str) {
        let refused = match &self.method {
            Method::Sso(_) => code == ID_TOKEN_INVALID,
            _ => true,
        };
        if refused
            && let Some((file, key, _)) = self.login_cache()
            && read_entry(file, key).is_some()
        {
            let expired = OauthTokens {
                access_token: Secret(String::new()),
                renew_after: 0,
                refresh_token: None,
                refresh_expires_at: None,
            };
            if let Err(error) = write_entry(file, key, &expired) {
                say(&format!(
                    "warning: cannot clear the sign-in token in {}: {error}",
                    file.display()
                ));
            }
        }
    }

    /// The same authenticator caching a password's MFA token or a browser sign-in's ID token in `file`.
    #[cfg(test)]
    pub(crate) fn with_token_cache_file(mut self, file: PathBuf) -> Self {
        let cache = match &mut self.method {
            Method::Password(login) => login.mfa_cache.as_mut(),
            Method::Sso(login) => login.id_token_cache.as_mut(),
            _ => None,
        };
        if let Some((cached, _)) = cache {
            *cached = file;
        }
        self
    }

    /// The same authenticator signing in in the browser through `io`.
    #[cfg(test)]
    pub(crate) fn with_sign_in_io(mut self, io: SignInIo) -> Self {
        if let Method::Sso(login) = &mut self.method {
            login.io = io;
        }
        self
    }

    /// How this authenticator signs in, for `sqlload debug`: a browser sign-in names its token cache.
    pub fn describe(&self) -> String {
        match &self.method {
            Method::Token(_, PROGRAMMATIC_ACCESS_TOKEN) => "a programmatic access token".to_owned(),
            Method::Token(..) => "an OAuth access token".to_owned(),
            Method::ClientCredentials { client, .. } => format!(
                "OAuth client credentials (client {}, tokens from {})",
                client.client_id, client.token_url
            ),
            Method::KeyPair { .. } => "a key pair".to_owned(),
            Method::Sso(login) => match (&login.kind, &login.id_token_cache) {
                (SsoKind::Okta { url, .. }, _) => format!("Okta at {url}"),
                (SsoKind::Browser, Some((file, _))) => format!(
                    "browser single sign-on, ID tokens cached in {}",
                    file.display()
                ),
                (SsoKind::Browser, None) => "browser single sign-on".to_owned(),
            },
            Method::Password(login) => match &login.mfa_cache {
                None => "a password".to_owned(),
                Some((file, _)) => format!("a password, MFA tokens cached in {}", file.display()),
            },
            Method::Oauth { client, .. } => format!(
                "browser sign-in (OAuth client {}), tokens cached in {}",
                client.client_id,
                client.cache_file.display()
            ),
        }
    }

    fn cached_jwt(
        &self,
        key: &KeyPair,
        cached: &Mutex<Option<(Secret, u64)>>,
    ) -> Result<String, ApiError> {
        let now = (now_ms() / 1000) as u64;
        let mut guard = cached
            .lock()
            .map_err(|_| ApiError::Auth("JWT cache lock poisoned".to_owned()))?;
        if let Some((token, expires)) = guard.as_ref()
            && *expires > now + JWT_REFRESH_MARGIN_SECS
        {
            return Ok(token.expose().to_owned());
        }
        let token =
            sign_jwt(key, &self.qualified_user, now, JWT_LIFETIME_SECS).map_err(ApiError::Auth)?;
        *guard = Some((Secret(token.clone()), now + JWT_LIFETIME_SECS));
        Ok(token)
    }
}

/// A Snowflake account.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeConfig {
    pub account: String,
    pub user: String,
    pub auth: AuthConfig,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    pub database: String,
    pub schema: String,
    #[serde(default)]
    pub base_url: Option<String>,
    /// The connection's own session parameters and timeouts; a project connection's only.
    #[serde(skip)]
    pub session: SnowflakeSessionSettings,
}

impl AuthConfig {
    /// Whether this sign-in works only over a driver session, which takes any session parameter, rather than Snowflake's SQL API.
    pub fn driver_only(&self) -> bool {
        match self {
            Self::Password { .. } | Self::ExternalBrowser { .. } | Self::Okta { .. } => true,
            Self::Pat { .. }
            | Self::KeyPair { .. }
            | Self::Oauth { .. }
            | Self::OauthClientCredentials { .. }
            | Self::OauthAuthorizationCode { .. } => false,
        }
    }
}

/// A Snowflake connection's session settings, as the Snowflake connector names them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnowflakeSessionSettings {
    /// Session parameters every session starts with, by upper-case name; SQLLoad's own come after them and win.
    pub session_parameters: std::collections::BTreeMap<String, String>,
    /// Seconds each login request may take.
    pub login_timeout: Option<std::time::Duration>,
    /// Seconds each other request to Snowflake may take.
    pub network_timeout: Option<std::time::Duration>,
}

/// How sqlload authenticates to the warehouse.
#[derive(Debug, Clone, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthConfig {
    Pat {
        token: Secret,
    },
    /// A key pair's private key: a PEM file, or the key as base64-encoded DER, encrypted PKCS#8 with `passphrase`.
    KeyPair {
        #[serde(default)]
        private_key_file: Option<PathBuf>,
        #[serde(default)]
        private_key: Option<Secret>,
        #[serde(default)]
        passphrase: Option<Secret>,
    },
    /// An OAuth access token obtained elsewhere, such as from an identity provider; it is not renewed.
    Oauth {
        token: Secret,
    },
    /// OAuth client credentials, exchanged for access tokens at `token_request_url` (Snowflake's own token endpoint when unset), asking for `scope` (the role, when unset and the connection names one).
    OauthClientCredentials {
        client_id: String,
        client_secret: Secret,
        #[serde(default)]
        token_request_url: Option<String>,
        #[serde(default)]
        scope: Option<String>,
    },
    /// A password, with Duo MFA when the account needs it: `passcode`, a passcode at the end of the password, or else a push to approve. `cache_mfa_token` keeps the MFA token Snowflake returns, so later sign-ins skip the push. Works only over the driver protocol: it has no bearer token.
    #[serde(skip)]
    Password {
        password: Secret,
        #[serde(default)]
        passcode: Option<Secret>,
        #[serde(default)]
        passcode_in_password: bool,
        #[serde(default)]
        cache_mfa_token: bool,
    },
    /// Browser single sign-on (SAML) through the account's identity provider; `cache_id_token` keeps the ID token Snowflake returns, so later runs skip the browser. Works only over the driver protocol.
    #[serde(skip)]
    ExternalBrowser {
        cache_id_token: bool,
    },
    /// Native Okta: the user's Okta password, sent only to the Okta at `url`, for a SAML response Snowflake takes. Works only over the driver protocol.
    #[serde(skip)]
    Okta {
        url: String,
        password: Secret,
    },
    /// Sign in once in the browser (Snowflake OAuth for local applications, with PKCE); the tokens are cached and refreshed.
    OauthAuthorizationCode {
        /// A custom OAuth security integration's client; default Snowflake's built-in `LOCAL_APPLICATION`.
        #[serde(default)]
        client_id: Option<String>,
        #[serde(default)]
        client_secret: Option<Secret>,
        /// The redirect URI registered on a custom integration, on 127.0.0.1; default a free local port.
        #[serde(default)]
        redirect_uri: Option<String>,
    },
}
