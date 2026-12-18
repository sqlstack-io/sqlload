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
/// How long Snowflake honours an MFA token.
pub const MFA_TOKEN_LIFETIME_SECS: u64 = 4 * 60 * 60;
/// Why a password sign-in can't call Snowflake's REST APIs.
pub const PASSWORD_HAS_NO_BEARER: &str = "a password sign-in works only over a driver session, not Snowflake's SQL API, Snowpipe or Snowpipe Streaming";
/// The driver-protocol `AUTHENTICATOR` of a workload identity login.
pub const WORKLOAD_IDENTITY: &str = "WORKLOAD_IDENTITY";
/// Why a workload identity sign-in can't call Snowflake's REST APIs.
pub const WORKLOAD_IDENTITY_HAS_NO_BEARER: &str = "a workload identity sign-in works only over a driver session, not Snowflake's SQL API, Snowpipe or Snowpipe Streaming";
/// The audience workload identity attestations are made out to.
pub const SNOWFLAKE_AUDIENCE: &str = "snowflakecomputing.com";
/// The Entra ID resource an Azure token is asked for when `workload_identity_entra_resource` is unset: Snowflake's own application.
pub const DEFAULT_ENTRA_RESOURCE: &str = "api://fd3f753b-eed3-462c-b6a7-a4b5bb650aad";
/// GCP's metadata server.
pub const GCP_METADATA_URL: &str = "http://metadata.google.internal";
/// Azure's and AWS's instance metadata service.
pub const INSTANCE_METADATA_URL: &str = "http://169.254.169.254";
/// The ECS container credentials endpoint a relative URI is under.
pub const ECS_CREDENTIALS_URL: &str = "http://169.254.170.2";
/// How long one request to a metadata service may take.
pub const METADATA_TIMEOUT_SECS: u64 = 10;
/// How long an IMDSv2 session asked for lasts, in seconds.
pub const IMDS_SESSION_SECS: &str = "300";
/// The STS action and version of the request an AWS attestation signs.
pub const GET_CALLER_IDENTITY_QUERY: &str = "Action=GetCallerIdentity&Version=2011-06-15";
/// The session name of a web identity's assumed role when `AWS_ROLE_SESSION_NAME` is unset.
pub const WEB_IDENTITY_SESSION_NAME: &str = "sqlload";
/// Why an OIDC workload identity sign-in can't sign in without a token.
pub const OIDC_NEEDS_TOKEN: &str = "workload_identity_provider = \"OIDC\" needs token";
/// The most of a metadata service's or STS's error text an error shows.
pub const METADATA_ERROR_CHARS: usize = 300;
/// The host suffixes of Snowflake's own login hosts, the only ones a workload identity attestation is sent to besides this machine.
pub const SNOWFLAKE_HOST_SUFFIXES: &[&str] = &[
    ".snowflakecomputing.com",
    ".snowflakecomputing.cn",
    ".snowflakecomputing.mil",
];
/// The hosts besides this machine's a plain-http `AWS_CONTAINER_CREDENTIALS_FULL_URI` may name: ECS's and EKS Pod Identity's credentials addresses.
pub const CONTAINER_CREDENTIALS_HOSTS: &[&str] =
    &["169.254.170.2", "169.254.170.23", "fd00:ec2::23"];
/// AWS region prefixes of partitions whose STS host is not `sts.{region}.amazonaws.com`: China, the isolated regions and the European Sovereign Cloud.
pub const OTHER_PARTITION_REGION_PREFIXES: &[&str] = &["cn-", "us-iso", "eu-iso", "eusc-"];
/// The scheme of a plain-http address.
pub const PLAIN_SCHEME: &str = "http";
