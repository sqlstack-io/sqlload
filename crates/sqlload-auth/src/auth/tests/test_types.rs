use std::collections::BTreeSet;

/// A token needed with what the cache, the fake Snowflake and the terminal hold.
pub(crate) struct TokenLifecycleTestCase {
    pub(crate) description: &'static str,
    /// The access token this connection already holds, its seconds until renewal, and its refresh token.
    pub(crate) held: Option<(&'static str, i64, Option<&'static str>)>,
    /// The cached access token, its seconds until renewal, and its refresh token.
    pub(crate) cached: Option<(&'static str, i64, Option<&'static str>)>,
    /// Refresh tokens Snowflake refuses.
    pub(crate) revoked: &'static [&'static str],
    /// Whether a terminal is there to sign in from.
    pub(crate) terminal: bool,
    /// Whether the browser opens (else the address is pasted).
    pub(crate) browser: bool,
    /// The user the browser signs in as.
    pub(crate) username: &'static str,
    /// The connection's `user`; empty when it names none.
    pub(crate) user: &'static str,
    /// Who an earlier sign-in this run signed in as, for a connection naming no user.
    pub(crate) signed_in_before: Option<&'static str>,
    /// The error Snowflake redirects with instead of a code.
    pub(crate) refusal: Option<&'static str>,
    /// The token, or text the error contains.
    pub(crate) expected_outcome: &'static str,
    /// The grant type of every token request, in order.
    pub(crate) expected_grants: &'static [&'static str],
    /// The refresh token cached afterwards.
    pub(crate) expected_cached_refresh: Option<&'static str>,
}

/// Where a sign-in ended, as the browser's redirect or a pasted address.
pub(crate) struct RedirectCodeTestCase {
    pub(crate) description: &'static str,
    pub(crate) redirected: &'static str,
    /// The code, or text the error contains.
    pub(crate) expected_outcome: &'static str,
}

/// The role a sign-in asks for.
pub(crate) struct ScopeTestCase {
    pub(crate) description: &'static str,
    pub(crate) role: Option<&'static str>,
    pub(crate) expected_scope: &'static str,
}

/// Sign-ins of several users cached one after another.
pub(crate) struct TokenCacheTestCase {
    pub(crate) description: &'static str,
    pub(crate) users: &'static [&'static str],
    /// The access token read back for each user.
    pub(crate) expected_tokens: &'static [&'static str],
    /// The cache file's permission bits on Unix.
    pub(crate) expected_mode: u32,
}

/// What the fake OAuth server was asked, and how it answers.
#[derive(Debug, Default)]
pub(crate) struct FakeOauth {
    /// The grant type of every token request, in order.
    pub(crate) grants: Vec<String>,
    /// The last authorization request's PKCE challenge, which a code exchange's verifier must match.
    pub(crate) challenge: String,
    pub(crate) revoked: BTreeSet<String>,
    pub(crate) username: String,
    pub(crate) refusal: Option<String>,
    pub(crate) issued: u32,
}

/// What one token request came to.
pub(crate) struct LifecycleOutcome {
    /// The token, or the error.
    pub(crate) outcome: String,
    pub(crate) grants: Vec<String>,
    pub(crate) cached_refresh: Option<String>,
    /// What asking a second time gave, and how many token requests had been made by then.
    pub(crate) repeated: (String, usize),
}

/// When to renew an access token issued at second 1000.
pub(crate) struct RenewAfterTestCase {
    pub(crate) description: &'static str,
    pub(crate) lifetime: Option<u64>,
    pub(crate) expected_renew_after: u64,
}

/// A PKCE verifier and the S256 challenge it gives.
pub(crate) struct ChallengeTestCase {
    pub(crate) description: &'static str,
    pub(crate) verifier: &'static str,
    pub(crate) expected_challenge: &'static str,
}

/// An access token a Google user's client needs, with what the connection, the cache, the fake Google and the terminal hold.
pub(crate) struct UserTokenTestCase {
    pub(crate) description: &'static str,
    /// The connection's own refresh token.
    pub(crate) configured: Option<&'static str>,
    /// The cached access token, its seconds until renewal, and its refresh token.
    pub(crate) cached: Option<(&'static str, i64, &'static str)>,
    /// The access token the server just refused, which the client holds as unexpired.
    pub(crate) refused: Option<&'static str>,
    /// Refresh tokens Google refuses as revoked; `unavailable` makes its token endpoint fail with 503, and `broken` with a 500 and an HTML page.
    pub(crate) revoked: &'static [&'static str],
    /// The client secret sent; the fake takes only `secret`.
    pub(crate) client_secret: &'static str,
    /// Whether a terminal is there to consent from, with a browser that follows the consent.
    pub(crate) terminal: bool,
    /// The token, or text the error contains.
    pub(crate) expected_outcome: &'static str,
    /// The grant type of every token request, in order.
    pub(crate) expected_grants: &'static [&'static str],
    /// The refresh token cached afterwards.
    pub(crate) expected_cached_refresh: Option<&'static str>,
    /// Whether the error is one a rerun may fix.
    pub(crate) expected_retryable: bool,
    /// What asking again gives (the token, or text the error contains), and the token requests made by then.
    pub(crate) expected_repeated: (&'static str, usize),
}

/// What the fake Google OAuth server was asked, and how it answers.
#[derive(Debug, Default)]
pub(crate) struct FakeGoogle {
    pub(crate) grants: Vec<String>,
    /// The last consent's PKCE challenge, which a code exchange's verifier must match.
    pub(crate) challenge: String,
    pub(crate) revoked: Vec<String>,
    pub(crate) issued: u32,
}

/// What one token request came to.
pub(crate) struct UserTokenOutcome {
    /// The token, or the error.
    pub(crate) outcome: String,
    pub(crate) retryable: bool,
    pub(crate) grants: Vec<String>,
    pub(crate) cached_refresh: Option<String>,
    /// What asking again gave, and how many token requests had been made by then.
    pub(crate) repeated: (String, usize),
}

/// A key pair's private key, read from a fixture as a file or inline.
pub(crate) struct KeyPairTestCase {
    pub(crate) description: &'static str,
    /// A fixture file read as `private_key_file`, or `None` for `inline`.
    pub(crate) file: Option<&'static str>,
    /// A fixture whose text is the inline `private_key`.
    pub(crate) inline: Option<&'static str>,
    pub(crate) passphrase: Option<&'static str>,
    /// `fingerprint matches: true, JWT verifies: true` when it loads as the fixture key pair, else text the error contains.
    pub(crate) expected_outcome: &'static str,
}

/// A key-pair sign-in naming the fixture `file`, the inline fixture `inline`, both or neither.
pub(crate) struct KeySourcesTestCase {
    pub(crate) description: &'static str,
    pub(crate) file: Option<&'static str>,
    pub(crate) inline: Option<&'static str>,
    /// `built`, or text the refusal contains.
    pub(crate) expected_outcome: &'static str,
}

/// An authenticator for an OAuth token obtained elsewhere.
pub(crate) struct OauthTokenTestCase {
    pub(crate) description: &'static str,
    pub(crate) token: &'static str,
    /// The bearer token as `token type`, the login fields as JSON, and the description, joined with ` / `.
    pub(crate) expected_outcome: &'static str,
}

/// What a fake OAuth token endpoint saw of client-credentials requests, and how long the tokens it issues last.
#[derive(Debug, Default)]
pub(crate) struct FakeClientCredentials {
    pub(crate) expires_in: u64,
    /// Each request's path, `Authorization` header and form, in order.
    pub(crate) requests: Vec<(String, String, String)>,
}

/// A token endpoint address and whether a client secret may be sent to it.
pub(crate) struct TokenUrlTestCase {
    pub(crate) description: &'static str,
    pub(crate) url: &'static str,
    /// The address taken, or how the refusal starts after `refused: `.
    pub(crate) expected_outcome: &'static str,
}

/// A Snowflake connection signing in with OAuth client credentials against the fake.
pub(crate) struct ClientCredentialsTestCase {
    pub(crate) description: &'static str,
    pub(crate) client_secret: &'static str,
    pub(crate) role: Option<&'static str>,
    /// The token endpoint's path on the fake, or `None` for Snowflake's own.
    pub(crate) token_path: Option<&'static str>,
    pub(crate) scope: Option<&'static str>,
    /// How long each token lasts, in seconds.
    pub(crate) expires_in: u64,
    /// Each of two calls' token as `token type`, joined with `, `, or text the error contains.
    pub(crate) expected_outcome: &'static str,
    /// The path and form of each request the fake saw.
    pub(crate) expected_requests: &'static [(&'static str, &'static str)],
}

/// A workload identity sign-in against the fake metadata services, with an environment whose `{base}` is the fake's address, `{token_file}` a web identity token file and `{auth_token_file}` a container authorization token file.
pub(crate) struct WorkloadIdentityTestCase {
    pub(crate) description: &'static str,
    /// `AWS`, `GCP`, `AZURE` or `OIDC`.
    pub(crate) provider: crate::auth::models::WorkloadProvider,
    pub(crate) token: Option<&'static str>,
    pub(crate) entra_resource: Option<&'static str>,
    pub(crate) host: Option<&'static str>,
    /// The connection's account, and the `base_url` that overrides the login host when set.
    pub(crate) login: (&'static str, Option<&'static str>),
    pub(crate) environment: &'static [(&'static str, &'static str)],
    /// Whether the metadata services answer, else nothing listens where they should be.
    pub(crate) metadata_up: bool,
    /// Text the outcome contains: the login fields (an AWS attestation decoded to its URL, method, audience, host, key and session token), how the sign-in describes itself and why it has no bearer, or the error.
    pub(crate) expected_outcome: &'static [&'static str],
    /// Each request the fake saw, as `METHOD path?query`.
    pub(crate) expected_requests: &'static [&'static str],
}

/// An STS `GetCallerIdentity` request signed at a fixed time.
pub(crate) struct CallerIdentityTestCase {
    pub(crate) description: &'static str,
    pub(crate) session_token: Option<&'static str>,
    pub(crate) region: &'static str,
    /// `workload_identity_host`.
    pub(crate) host: &'static str,
    pub(crate) now_ms: i64,
    pub(crate) expected_url: &'static str,
    pub(crate) expected_date: &'static str,
    pub(crate) expected_authorization: &'static str,
}

/// A `workload_identity_host` as the connection gives it.
pub(crate) struct StsHostTestCase {
    pub(crate) description: &'static str,
    pub(crate) host: &'static str,
    /// The base URL and authority signed, joined with a space, or how the refusal starts after `refused: `.
    pub(crate) expected_outcome: &'static str,
}

pub(crate) struct SharedOauthTestCase {
    pub(crate) description: &'static str,
    /// The connections of the first and the second authenticator.
    pub(crate) connections: (
        crate::auth::models::SnowflakeConfig,
        crate::auth::models::SnowflakeConfig,
    ),
    /// What happens between the two: nothing, or a new command starting.
    pub(crate) between: fn(),
    pub(crate) expected_shared: bool,
}
