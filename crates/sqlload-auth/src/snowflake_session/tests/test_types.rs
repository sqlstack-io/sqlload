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
    /// How many separate runs sign in, one after another, sharing the MFA token cache.
    pub(crate) runs: usize,
    /// Text the last run's error contains, or `None` when every run's statement succeeds.
    pub(crate) expected_error: Option<&'static str>,
    /// Each login request the fake saw: `password method passcode token in-flight mfa-asked`, `-` for absent.
    pub(crate) expected_logins: &'static [&'static str],
}

/// A single sign-on against a fake Snowflake that is also the fake Okta.
pub(crate) struct SsoLoginTestCase {
    pub(crate) description: &'static str,
    /// `browser`, or `okta` with this Okta password.
    pub(crate) okta_password: Option<&'static str>,
    pub(crate) cache_id_token: bool,
    /// An ID token already cached before the first run.
    pub(crate) cached_id_token: Option<&'static str>,
    pub(crate) terminal: bool,
    /// Whether a browser opens; when not, the person pastes the address it ended on.
    pub(crate) opens_browser: bool,
    /// Snowflake names an Okta token endpoint on another host.
    pub(crate) foreign_okta: bool,
    /// Okta's SAML response posts back to another site.
    pub(crate) foreign_post_back: bool,
    pub(crate) runs: usize,
    pub(crate) expected_error: Option<&'static str>,
    pub(crate) expected_requests: &'static [&'static str],
}

/// One request to the browser sign-in listener and how it is answered.
pub(crate) struct SsoAnswerTestCase {
    pub(crate) description: &'static str,
    pub(crate) request: &'static str,
    pub(crate) expected_token: Option<&'static str>,
    pub(crate) expected_status: &'static str,
    /// Text the response contains; empty for none.
    pub(crate) expected_text: &'static str,
}
