pub(crate) const SESSION_EXPIRED: &str = "390112";
pub(crate) const QUERY_IN_PROGRESS: [&str; 2] = ["333333", "333334"];
/// A login's `nextAction` when Duo MFA waits for a push to be approved.
pub(crate) const MFA_PUSH_ACTIONS: [&str; 2] =
    ["EXT_AUTHN_DUO_ALL", "EXT_AUTHN_DUO_PUSH_N_PASSCODE"];
/// A login's `nextAction` once the push is approved: one more login request gets the session.
pub(crate) const MFA_APPROVED: &str = "EXT_AUTHN_SUCCESS";
/// A login's `nextAction` when the password must be changed first.
pub(crate) const PASSWORD_CHANGE: &str = "PWD_CHANGE";
/// The headers that give S3 the key of a result chunk encrypted with a customer key (SSE-C).
pub(crate) const SSE_C_ALGORITHM: &str = "x-amz-server-side-encryption-customer-algorithm";
pub(crate) const SSE_C_KEY: &str = "x-amz-server-side-encryption-customer-key";
pub(crate) const SSE_C_AES: &str = "AES256";
/// The `statementTypeId`s of DML, such as `COPY INTO`, whose `total` counts the rows it changed rather than the rows it returns.
pub(crate) const DML_STATEMENT_TYPES: std::ops::Range<u64> = 0x3000..0x4000;

/// How long a login request may take unless the connection sets `login_timeout`: the Snowflake connector's default.
pub(crate) const LOGIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
/// How long another request may take unless the connection sets `network_timeout`: the HTTP client's own limit.
pub(crate) const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
/// A login's code when Snowflake refuses a cached ID token, which then has to be signed in for again.
pub(crate) const ID_TOKEN_INVALID: &str = "390195";
