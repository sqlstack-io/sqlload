pub const PROGRAMMATIC_ACCESS_TOKEN: &str = "PROGRAMMATIC_ACCESS_TOKEN";
pub const KEYPAIR_JWT: &str = "KEYPAIR_JWT";
/// The driver-protocol `AUTHENTICATOR` of a key-pair login.
pub const SNOWFLAKE_JWT: &str = "SNOWFLAKE_JWT";
/// The PEM label of an encrypted PKCS#8 key.
pub const ENCRYPTED_PKCS8_LABEL: &str = "BEGIN ENCRYPTED PRIVATE KEY";
/// The header of a PEM key encrypted in OpenSSL's old format.
pub const LEGACY_ENCRYPTED_PEM_MARK: &str = "Proc-Type: 4,ENCRYPTED";
/// The OAuth scope that asks for a role, as the Snowflake connector writes it when none is given.
pub const ROLE_SCOPE_PREFIX: &str = "session:role:";
/// Snowflake accepts key-pair JWTs for at most one hour.
pub const JWT_LIFETIME_SECS: u64 = 3540;
pub const JWT_REFRESH_MARGIN_SECS: u64 = 300;
pub const OAUTH: &str = "OAUTH";
/// The client of Snowflake's built-in `SNOWFLAKE$LOCAL_APPLICATION` integration; its secret is the same.
pub const LOCAL_APPLICATION: &str = "LOCAL_APPLICATION";
/// Refresh an OAuth access token this long before it expires (half its lifetime when that is shorter).
pub const OAUTH_REFRESH_MARGIN_SECS: u64 = 60;
/// How long Snowflake's access tokens last unless the integration says otherwise.
pub const DEFAULT_ACCESS_LIFETIME_SECS: u64 = 600;
/// The token cache, below the user's cache folder.
pub const TOKEN_CACHE_FILE: &str = "sqlload/snowflake-tokens.json";
/// The Google sign-in cache, below the user's cache folder.
pub const GOOGLE_TOKEN_CACHE_FILE: &str = "sqlload/google-tokens.json";
/// The provider of Google sign-ins, as messages name it.
pub const GOOGLE_PROVIDER: &str = "Google";
/// What the browser shows when Snowflake sent back an error instead of a code.
pub const SIGN_IN_FAILED_PAGE: &str = "<!doctype html><title>SQLLoad</title><p>The {provider} sign-in failed. Return to the terminal for the reason.</p>";
/// Where the browser sign-in redirects to: SQLLoad listens there.
pub const LOOPBACK_HOST: &str = "127.0.0.1";
pub const LOOPBACK_SCHEME: &str = "http";
/// The scheme a token endpoint off this machine must use, so the client secret never crosses the network in clear text.
pub const SECURE_SCHEME: &str = "https";
/// The host name of this machine.
pub const LOCALHOST: &str = "localhost";
/// How long the browser sign-in may take before SQLLoad stops waiting.
pub const SIGN_IN_TIMEOUT_SECS: u64 = 300;
/// How long one connection to the sign-in listener may take to send its request.
pub const REDIRECT_READ_TIMEOUT_SECS: u64 = 10;
/// How often, and how many milliseconds apart, SQLLoad checks whether the browser opener failed before taking the browser as opened.
pub const BROWSER_CHECKS: u32 = 20;
pub const BROWSER_CHECK_MILLIS: u64 = 100;
/// What a request to the sign-in listener that is not this sign-in's redirect gets.
pub const NOT_THIS_SIGN_IN_PAGE: &str = "<!doctype html><title>SQLLoad</title><p>This is not the {provider} sign-in SQLLoad is waiting for.</p>";
/// The most of a redirect request SQLLoad reads.
pub const REDIRECT_REQUEST_LIMIT: usize = 16 * 1024;
/// What the browser shows once the sign-in reached SQLLoad.
pub const SIGNED_IN_PAGE: &str = "<!doctype html><title>SQLLoad</title><p>Signed in to {provider}. You can close this tab and return to the terminal.</p>";
/// The name in the pages above.
pub const PROVIDER_PLACEHOLDER: &str = "{provider}";
/// The header naming the length of a request's body.
pub const CONTENT_LENGTH_HEADER: &str = "content-length";
/// The header naming the site a browser request came from.
pub const ORIGIN_HEADER: &str = "origin";
/// The `Origin` a browser sends from a page with no site of its own, such as a file.
pub const OPAQUE_ORIGIN: &str = "null";
/// The query parameter and JSON field the sign-in redirect carries Snowflake's token in.
pub const TOKEN_PARAMETER: &str = "token";
/// The address a bare request target is read against to find its token.
pub const TOKEN_URL_BASE: &str = "http://127.0.0.1/";
/// The longest HTML character reference decoded, from its `&` to before its `;`.
pub const HTML_REFERENCE_MAX_CHARS: usize = 10;
/// The provider of Snowflake sign-ins, as messages name it.
pub const SNOWFLAKE_PROVIDER: &str = "Snowflake";
/// Google's OAuth authorization endpoint, where a person consents in the browser.
pub const GOOGLE_AUTHORIZE_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
/// Google's OAuth token endpoint.
pub const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
/// The error Google's token endpoint answers a revoked, expired or unknown refresh token or code with.
pub const INVALID_GRANT: &str = "invalid_grant";
/// How long Google's access tokens last when the answer doesn't say, in seconds.
pub const DEFAULT_GOOGLE_TOKEN_SECS: u64 = 3600;
/// The most of a Google token endpoint's error text an error shows.
pub const GOOGLE_ERROR_CHARS: usize = 300;
/// What the token cache keys an MFA token by, after the account URL and user.
pub const MFA_TOKEN_CACHE_KEY: &str = "MFA";
/// How long Snowflake honours a cached MFA or ID token.
pub const CACHED_LOGIN_TOKEN_LIFETIME_SECS: u64 = 4 * 60 * 60;
/// Why a password sign-in can't call Snowflake's REST APIs.
pub const PASSWORD_HAS_NO_BEARER: &str = "a password, browser single sign-on or Okta sign-in works only over a driver session, not Snowflake's SQL API, Snowpipe or Snowpipe Streaming";
/// The driver-protocol `AUTHENTICATOR` of browser single sign-on.
pub const EXTERNAL_BROWSER: &str = "EXTERNALBROWSER";
/// The driver-protocol `AUTHENTICATOR` of a login with a cached ID token.
pub const ID_TOKEN: &str = "ID_TOKEN";
/// What the token cache keys an ID token by, after the account URL and user.
pub const ID_TOKEN_CACHE_KEY: &str = "ID_TOKEN";
/// The login response fields a password's MFA token and a browser sign-in's ID token come back in.
pub const MFA_TOKEN_FIELD: &str = "mfaToken";
pub const ID_TOKEN_FIELD: &str = "idToken";
/// The `RelayState` the connector asks Okta for with a one-time token.
pub const OKTA_RELAY_STATE: &str = "/some/deep/link";
