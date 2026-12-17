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
