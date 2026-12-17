pub(crate) struct SequenceIdsTestCase {
    pub(crate) description: &'static str,
    pub(crate) threads: usize,
    pub(crate) each: usize,
    pub(crate) expected_unique: usize,
}

/// A password sign-in against a fake login endpoint whose account needs Duo MFA when `mfa_required`.
pub(crate) struct PasswordLoginTestCase {
    pub(crate) description: &'static str,
    pub(crate) password: &'static str,
    pub(crate) passcode: Option<&'static str>,
    pub(crate) passcode_in_password: bool,
    pub(crate) cache_mfa_token: bool,
    pub(crate) mfa_required: bool,
    /// An MFA token already cached before the first run.
    pub(crate) cached_mfa_token: Option<&'static str>,
    /// How many separate runs sign in, one after another, sharing the MFA token cache.
    pub(crate) runs: usize,
    /// Text the last run's error contains, or `ok` when every run's statement succeeds.
    pub(crate) expected_outcome: &'static str,
    /// Each login request the fake saw: `password method passcode token in-flight mfa-asked`, `-` for absent.
    pub(crate) expected_logins: &'static [&'static str],
    /// What the MFA token cache holds afterwards: `nothing cached`, or the token and whether its renewal is due.
    pub(crate) expected_cache: &'static str,
}

/// A password sign-in asked for a bearer token.
pub(crate) struct PasswordBearerTestCase {
    pub(crate) description: &'static str,
    pub(crate) password: &'static str,
    /// Text the refusal contains.
    pub(crate) expected_outcome: &'static str,
    /// Whether the authenticator's debug output shows the password.
    pub(crate) expected_password_shown: bool,
}

/// Statements run one after another in one password session against a fake whose sessions last a second.
pub(crate) struct SessionRenewalTestCase {
    pub(crate) description: &'static str,
    /// Each statement, and how long to wait before it in milliseconds.
    pub(crate) steps: &'static [(&'static str, u64)],
    /// Each statement's row count or error, joined with `, `.
    pub(crate) expected_outcome: &'static str,
    /// Each request the fake saw: its path and session token.
    pub(crate) expected_requests: &'static [&'static str],
}

/// The fake account: whether it needs MFA, and a summary of each login request it saw.
#[derive(Default)]
pub(crate) struct FakeLogin {
    pub(crate) mfa_required: bool,
    pub(crate) logins: Vec<String>,
    pub(crate) sessions: usize,
    /// Whether the login a push is pending for asked for an MFA token: Snowflake keeps it with the in-flight context.
    pub(crate) mfa_asked_in_flight: bool,
}

/// What the fake saw: each request's path and the session token it sent.
#[derive(Default)]
pub(crate) struct RenewalFake {
    pub(crate) requests: Vec<String>,
    pub(crate) sessions: usize,
    /// Answer the next result poll with an expired session.
    pub(crate) expire_poll: bool,
}

/// A connection's session parameters merged with the ones SQLLoad sets.
pub(crate) struct SessionParametersTestCase {
    pub(crate) description: &'static str,
    pub(crate) configured: &'static [(&'static str, &'static str)],
    pub(crate) own: serde_json::Value,
    pub(crate) expected_parameters: serde_json::Value,
}
