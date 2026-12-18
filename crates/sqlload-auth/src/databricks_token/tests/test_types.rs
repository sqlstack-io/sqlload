use std::sync::atomic::AtomicUsize;

/// The fake token server: how many tokens it has issued, and the lifetime in seconds it gives each.
pub(crate) struct Issuer {
    pub(crate) issued: AtomicUsize,
    pub(crate) lifetime_secs: i64,
}

/// One request for a Databricks token against a fresh fake token server.
pub(crate) struct AccessTokenTestCase {
    pub(crate) description: &'static str,
    /// The token already kept and its seconds until expiry.
    pub(crate) kept: Option<(&'static str, i64)>,
    /// The token the server refused, when the request follows a refusal.
    pub(crate) refused: Option<&'static str>,
    pub(crate) sign_in: crate::databricks_token::models::DatabricksSignIn,
    /// The lifetime in seconds of the tokens the fake issues.
    pub(crate) lifetime_secs: i64,
    /// The token returned, or text the error starts with.
    pub(crate) expected_outcome: &'static str,
    /// How many tokens the fake issued.
    pub(crate) expected_issued: usize,
}
